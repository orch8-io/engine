fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure()
        .file_descriptor_set_path(
            std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("orch8_descriptor.bin"),
        )
        .build_server(true)
        .build_client(true)
        // Ubuntu 22.04 ships protoc 3.12, where proto3 optional fields still
        // require the compatibility flag. Newer protoc versions accept it too.
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(&["../proto/orch8.proto"], &["../proto"])?;
    Ok(())
}
