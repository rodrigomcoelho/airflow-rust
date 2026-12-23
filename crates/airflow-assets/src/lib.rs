//! Assets and asset aliases served from the metadata database.

#![deny(unsafe_code)]

pub mod events;
pub mod mappers;
pub mod port;

pub use port::{
    Asset, AssetAlias, AssetAliasCollection, AssetCollection, AssetParams, AssetWatcher,
    CreateEventError, CreateEventTeams, CreatedAssetEvent, DagScheduleAssetReference,
    LastAssetEvent, ListParams, QueryError, QueuedEvent, QueuedEventCollection,
    TaskInletAssetReference, TaskOutletAssetReference, alias, alias_by_id, alias_list, aliases,
    asset, asset_by_id, asset_events_not_ported, asset_list, asset_list_scoped, asset_not_found,
    assets, create_asset_event, dag_asset_queued_event, delete_queued_events, parse_alias_params,
    parse_asset_params, parse_before, parse_ui_asset_params, queued_events, queued_events_for_dag,
};
pub mod partitions;
pub mod state_store;
pub mod upstream_events;
