//! Pools, Variables and Connections served from the metadata database.

#![deny(unsafe_code)]

pub mod bulk;
pub mod port;
pub mod secret;

pub use bulk::{
    BulkDb, BulkFailure, BulkOnExistence, BulkOnNonExistence, OpError, OpResult, RestPoolEntity,
    RestVariableEntity, begin_bulk, bulk_create_connections, bulk_create_pools,
    bulk_create_variables, bulk_delete_connections, bulk_delete_pools, bulk_delete_variables,
    bulk_update_connections, bulk_update_pools, bulk_update_variables,
};
pub use port::{
    ConnectionBulkBody, ConnectionCollection, ConnectionListParams, ConnectionResponse,
    ConnectionTest, NewConnectionTest, PoolCollection, PoolListError, PoolListParams, PoolResponse,
    VariableCollection, VariableListError, VariableListParams, VariableResponse, connection,
    connection_exists, connection_team, connection_test_by_token, connections, connections_page,
    connections_page_scoped, create_default_connections, delete_connection_row, delete_connections,
    delete_pool, delete_variable_row, insert_connection, insert_connection_bulk,
    insert_connection_test, insert_pool, insert_variable, overwrite_connection_bulk, pool,
    pool_exists, pools, pools_page, pools_page_scoped, python_json_pretty, redact_value,
    should_hide_value_for_key, stored_connection_team, team_exists, update_connection,
    update_connection_bulk, update_connection_masked, update_pool, update_variable,
    update_variable_masked, upsert_variable_bulk, variable, variable_exists, variable_keys,
    variables, variables_page, variables_page_scoped,
};
