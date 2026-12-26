#!/usr/bin/env python
"""Decrypt and normalize the deferred_rows snapshot for start-from-trigger.

Reads the deferred task instances + their trigger kwargs from Postgres, decrypts
Fernet-encrypted kwargs using the stack's fernet key, and prints one line per TI
with the decrypted envelope (sorted keys) plus an encrypted=yes/no flag.
Must run inside the reference container where the env vars are set.
"""
import json
import os
import sys

import psycopg
from cryptography.fernet import Fernet

DSN = os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"].replace(
    "postgresql+psycopg://", "postgresql://"
).replace("+psycopg", "")

FERNET_KEY = os.environ["AIRFLOW__CORE__FERNET_KEY"]


def is_encrypted(text):
    if text is None:
        return False
    return not text.lstrip().startswith("{")


def decrypt(text):
    if text is None:
        return None
    if is_encrypted(text):
        fernet = Fernet(FERNET_KEY.encode())
        return fernet.decrypt(text.encode()).decode()
    return text


def main():
    conn = psycopg.connect(DSN)
    cur = conn.cursor()
    cur.execute("""
        select ti.task_id, ti.region_index, ti.try_number, ti.next_method,
               ti.next_kwargs::text, ti.trigger_timeout is not null,
               t.classpath, t.kwargs
          from task_instance ti left join trigger t on t.id = ti.trigger_id
         where ti.dag_id = 'start_from_trigger' and ti.run_id = 'sft_1'
           and ti.state = 'deferred'
         order by ti.task_id, ti.region_index
    """)
    rows = cur.fetchall()
    for r in rows:
        task_id, region_index, try_number, next_method, next_kwargs, has_timeout, classpath, kwargs = r
        kw_text = kwargs if kwargs is not None else ""
        enc_flag = "encrypted=yes" if is_encrypted(kw_text) else "encrypted=no"
        try:
            decrypted = decrypt(kw_text)
            if decrypted is None or decrypted == "":
                norm = "-"
            else:
                obj = json.loads(decrypted)
                norm = json.dumps(obj, sort_keys=True, separators=(",", ":"))
        except Exception as e:
            print(f"DECRYPT_ERROR: {e}", file=sys.stderr)
            sys.exit(1)
        try:
            next_norm = (
                json.dumps(json.loads(next_kwargs), sort_keys=True, separators=(",", ":"))
                if next_kwargs
                else "-"
            )
        except Exception as e:
            print(f"DECRYPT_ERROR: {e}", file=sys.stderr)
            sys.exit(1)
        print(
            f"deferred={task_id}|map={region_index}|try={try_number}"
            f"|next={next_method or '-'}|next_kwargs={next_norm}"
            f"|timeout={str(has_timeout).lower()}"
            f"|trigger={classpath or '-'}"
            f"|kwargs={norm}|{enc_flag}"
        )
    conn.close()


if __name__ == "__main__":
    main()
