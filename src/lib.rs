pub mod proto {
    tonic::include_proto!("ticker");
}

pub const FILE_DESCRIPTOR_SET: &[u8] =
    tonic::include_file_descriptor_set!("ticker_descriptor");
