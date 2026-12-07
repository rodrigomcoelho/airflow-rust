//! Pools, Variables and Connections served from the metadata database.

#![deny(unsafe_code)]

pub mod port;

pub use port::{
    ConnectionCollection, ConnectionListParams, ConnectionResponse, PoolCollection, PoolListError,
    PoolListParams, PoolResponse, VariableCollection, VariableListError, VariableListParams,
    VariableResponse, connection, connection_exists, connections, connections_page,
    delete_connection_row, delete_connections, delete_pool, delete_variable_row, insert_connection,
    insert_pool, insert_variable, pool, pool_exists, pools, pools_page, update_connection,
    update_pool, update_variable, update_variable_masked, variable, variable_exists, variable_keys,
    variables, variables_page,
};
