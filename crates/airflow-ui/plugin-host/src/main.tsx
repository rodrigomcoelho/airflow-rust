/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

/**
 * The permanent React island that mounts Airflow 3.4.0 plugin components inside the Dioxus UI.
 *
 * Contract with the Rust side (`crates/airflow-ui/src/plugins/island.rs`):
 *
 *   mountView(element, { bundleUrl, name, destination, props, theme })
 *   unmount(id)
 *   openAction({ id, bundleUrl, name, props, theme, trigger })
 *   closeAction(id)
 *
 * The island is loaded with a dynamic `import()` only when a page has a plugin contribution. It
 * publishes the same six globals as `ui/src/main.tsx` before importing a bundle, builds the same
 * Chakra system from the `/ui/config` theme, and reproduces `pages/ReactPlugin.tsx`'s component
 * resolution (the `globalThis[name]` slot, then `AirflowPlugin`) and failure behaviour (an empty
 * slot plus a console error).
 *
 * Sources (Airflow 3.4.1): `ui/src/main.tsx:48-55`, `ui/src/pages/ReactPlugin.tsx:36-107`,
 * `ui/src/components/PluginActions/PluginReactAction.tsx`,
 * `ui/src/components/PluginBoundary.tsx`,
 * `ui/src/context/ChakraCustomProvider.tsx`.
 */
import {
  Component,
  type ComponentType,
  type ErrorInfo,
  type ReactNode,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import * as React from "react";
import * as ReactDOM from "react-dom";
import { createRoot, type Root } from "react-dom/client";
import * as ReactJSXRuntime from "react/jsx-runtime";
import * as ReactRouterDOM from "react-router-dom";
import { MemoryRouter } from "react-router-dom";
import * as ChakraUI from "@chakra-ui/react";
import { Box, ChakraProvider, Spinner } from "@chakra-ui/react";
import * as EmotionReact from "@emotion/react";

import { createTheme, type ThemePayload } from "./theme";

// The plugin bundle contract: the official bootstrap externalises these modules to the globals
// published here. Chakra and Emotion matter for plugins such as HITL Review.
Object.assign(globalThis, {
  React,
  ReactDOM,
  ReactJSXRuntime,
  ReactRouterDOM,
  ChakraUI,
  EmotionReact,
});

type ReactPluginProps = Record<string, unknown>;
type PluginComponent = ComponentType<ReactPluginProps>;

export type MountPayload = {
  readonly bundleUrl: string;
  readonly name: string;
  readonly destination: string;
  readonly props: ReactPluginProps;
  readonly theme?: ThemePayload;
};

export type ActionPayload = {
  readonly id: string;
  readonly bundleUrl: string;
  readonly name: string;
  readonly props: ReactPluginProps;
  readonly theme?: ThemePayload;
  readonly trigger?: HTMLElement | null;
};

type System = ReturnType<typeof createTheme>;

// One system per distinct theme payload: the JSON is stable for a deployment, and building it on
// every slot would leak style elements.
const systems = new Map<string, System>();

function systemFor(theme: ThemePayload | undefined): System {
  const key = JSON.stringify(theme ?? null);
  let system = systems.get(key);
  if (system === undefined) {
    system = createTheme(theme);
    systems.set(key, system);
  }
  // `ReactPlugin` reads `globalThis.ChakraUISystem` in a plugin that wraps itself in a provider.
  Reflect.set(globalThis, "ChakraUISystem", system);
  return system;
}

const components = new Map<string, PluginComponent>();

/**
 * `loadPlugin` (`ReactPlugin.tsx:36-71`): import the bundle, then read the component from
 * `globalThis[name]` or the shared `AirflowPlugin` slot. A bundle that fails to load leaves the
 * slot empty and logs; the page around it keeps working.
 */
async function loadPlugin(bundleUrl: string, name: string): Promise<PluginComponent> {
  const key = `${bundleUrl}\u0000${name}`;
  const cached = components.get(key);
  if (cached !== undefined) {
    return cached;
  }

  Reflect.set(globalThis, "AirflowPlugin", undefined);
  await import(/* @vite-ignore */ new URL(bundleUrl, document.baseURI).href);

  let component = (globalThis as Record<string, unknown>)[name] as PluginComponent | undefined;
  if (component === undefined) {
    component = (globalThis as Record<string, unknown>).AirflowPlugin as PluginComponent | undefined;
    Reflect.set(globalThis, name, component);
  }
  if (typeof component !== "function") {
    throw new TypeError(`Expected function, got ${typeof component} for plugin ${name}`);
  }

  components.set(key, component);
  return component;
}

function usePluginComponent(bundleUrl: string, name: string): PluginComponent | null {
  const [component, setComponent] = useState<PluginComponent | null>(null);
  useEffect(() => {
    let cancelled = false;
    loadPlugin(bundleUrl, name)
      .then((loaded) => {
        if (!cancelled) {
          // Wrapped in a setter so React does not call the component as a lazy initializer.
          setComponent(() => loaded);
        }
      })
      .catch((error: unknown) => {
        console.error("Plugin component failed to load:", error);
        if (!cancelled) {
          setComponent(() => () => null);
        }
      });
    return () => {
      cancelled = true;
    };
  }, [bundleUrl, name]);
  return component;
}

/** The route without the deployment's base path, as the React UI's router reports it. */
function routerEntry(): string {
  const base = (document.querySelector<HTMLMetaElement>('meta[name="airflow-base-path"]')?.content ?? "")
    .replace(/\/+$/, "");
  const { pathname } = window.location;
  const route = base !== "" && `${pathname}/`.startsWith(`${base}/`) ? pathname.slice(base.length) || "/" : pathname;
  return `${route}${window.location.search}${window.location.hash}`;
}

function PluginSurface({
  component: Plugin,
  props,
  theme,
}: {
  readonly component: PluginComponent;
  readonly props: ReactPluginProps;
  readonly theme?: ThemePayload;
}) {
  const system = useMemo(() => systemFor(theme), [theme]);
  return (
    <ChakraProvider value={system}>
      <MemoryRouter initialEntries={[routerEntry()]}>
        <Plugin {...props} />
      </MemoryRouter>
    </ChakraProvider>
  );
}

/** The route coordinates, joined like upstream `ReactPlugin.tsx`'s boundary `resetKey`. */
function resetKeyFor(props: ReactPluginProps): string {
  return [props.assetId, props.dagId, props.runId, props.taskId, props.mapIndex].join("/");
}

function View({ payload }: { readonly payload: MountPayload }) {
  const Plugin = usePluginComponent(payload.bundleUrl, payload.name);
  if (Plugin === null) {
    // A base plugin sits above every page; upstream shows no spinner there.
    return payload.destination === "base" ? null : (
      <Box display="flex" justifyContent="center" padding="2">
        <Spinner size="sm" />
      </Box>
    );
  }
  return (
    // The route element stays mounted across Dags, runs and tasks, so a plugin that failed on one
    // gets another try on the next instead of staying hidden until a full reload.
    <PluginBoundary name={payload.name} resetKey={resetKeyFor(payload.props)}>
      <PluginSurface component={Plugin} props={payload.props} theme={payload.theme} />
    </PluginBoundary>
  );
}

/**
 * `PluginBoundary.tsx`: keeps a plugin's render or effect failure inside its own slot. Renders
 * nothing once it has caught, matching how a bundle that fails to load behaves.
 */
class PluginBoundary extends Component<
  { readonly name: string; readonly resetKey?: string; readonly children: ReactNode },
  { readonly failed: boolean }
> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  componentDidCatch(error: unknown, info: ErrorInfo) {
    console.error(`Plugin "${this.props.name}" failed to render`, error, info.componentStack);
  }

  componentDidUpdate(previous: { readonly resetKey?: string }) {
    if (this.state.failed && previous.resetKey !== this.props.resetKey) {
      this.setState({ failed: false });
    }
  }

  render() {
    return this.state.failed ? null : this.props.children;
  }
}

type OpenStore = {
  get: () => boolean;
  set: (open: boolean) => void;
  subscribe: (listener: () => void) => () => void;
};

function openStore(initial: boolean): OpenStore {
  let open = initial;
  const listeners = new Set<() => void>();
  return {
    get: () => open,
    set: (next) => {
      open = next;
      for (const listener of listeners) {
        listener();
      }
    },
    subscribe: (listener) => {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
  };
}

function ActionSurface({
  payload,
  store,
}: {
  readonly payload: ActionPayload;
  readonly store: OpenStore;
}) {
  const open = useSyncExternalStore(store.subscribe, store.get);
  const Plugin = usePluginComponent(payload.bundleUrl, payload.name);
  const triggerRef = useRef<HTMLElement | null>(payload.trigger ?? null);
  const system = useMemo(() => systemFor(payload.theme), [payload.theme]);
  const onClose = useCallback(() => store.set(false), [store]);

  if (Plugin === null) {
    return null;
  }
  return (
    <ChakraProvider value={system}>
      <MemoryRouter initialEntries={[routerEntry()]}>
        <PluginBoundary name={payload.name}>
          <Plugin {...payload.props} open={open} onClose={onClose} triggerRef={triggerRef} />
        </PluginBoundary>
      </MemoryRouter>
    </ChakraProvider>
  );
}

type ViewHandle = { readonly root: Root };
type ActionHandle = {
  readonly root: Root;
  readonly container: HTMLElement;
  readonly store: OpenStore;
};

const views = new Map<string, ViewHandle>();
const actions = new Map<string, ActionHandle>();

/** Mounts one `react_apps` component into the empty element the Rust slot rendered. */
export function mountView(element: HTMLElement | null, payload: MountPayload): void {
  if (element === null) {
    return;
  }
  const id = element.id;
  if (id === "") {
    console.error("Plugin host: the mount element has no id");
    return;
  }

  // Publish the system before the bundle import below: a plugin that reads
  // `globalThis.ChakraUISystem` at module scope must see the host theme, like it does upstream.
  systemFor(payload.theme);

  const root = createRoot(element);
  const previous = views.get(id);
  if (previous !== undefined) {
    // Reuse the root: a parent refresh must not remount the plugin (and lose its state).
    previous.root.render(<View payload={payload} />);
    return;
  }
  root.render(<View payload={payload} />);
  views.set(id, { root });
}

/** Unmounts a view or action surface. The Rust side calls it when the slot leaves the page. */
export function unmount(id: string): void {
  const view = views.get(id);
  if (view !== undefined) {
    view.root.unmount();
    views.delete(id);
  }

  const action = actions.get(id);
  if (action !== undefined) {
    action.root.unmount();
    action.container.remove();
    actions.delete(id);
  }
}

/**
 * Opens a React action. The first call mounts the plugin; later calls only flip `open`, which is
 * upstream's "mount on first click, stay mounted after onClose" behaviour.
 */
export function openAction(payload: ActionPayload): void {
  // Same reason as `mountView`: the theme is global to plugin bundles and must exist before the
  // first import.
  systemFor(payload.theme);

  let handle = actions.get(payload.id);
  if (handle === undefined) {
    const container = document.createElement("div");
    container.id = `${payload.id}-root`;
    document.body.appendChild(container);
    const root = createRoot(container);
    const store = openStore(true);
    root.render(<ActionSurface payload={payload} store={store} />);
    handle = { root, container, store };
    actions.set(payload.id, handle);
  }
  handle.store.set(true);
}

/** Tells an opened action to close without unmounting it, like `onClose` upstream. */
export function closeAction(id: string): void {
  actions.get(id)?.store.set(false);
}

function unmountAll(): void {
  for (const id of [...views.keys(), ...actions.keys()]) {
    unmount(id);
  }
}

window.addEventListener("pagehide", unmountAll);
