//! Pools, Variables and Connections served from the metadata database.

#![deny(unsafe_code)]

pub mod port;

pub use port::{
    ConnectionCollection, ConnectionResponse, PoolCollection, PoolResponse, VariableCollection,
    VariableResponse, connection, connection_exists, connections, delete_connection_row,
    delete_pool, delete_variable_row, insert_connection, insert_pool, insert_variable, pool,
    pool_exists, pools, update_connection, update_pool, update_variable, variable, variable_exists,
    variable_keys, variables,
};
