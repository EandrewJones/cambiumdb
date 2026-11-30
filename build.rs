fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Use the project-local protoc (installed via `make protoc`)
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").unwrap();
    let protoc = std::path::PathBuf::from(&manifest_dir).join(".protoc/bin/protoc");
    if protoc.exists() {
        std::env::set_var("PROTOC", &protoc);
    }

    tonic_build::configure()
        .bytes(["."])
        .compile_protos(&["proto/cambiumdb/v1/cambiumdb.proto"], &["proto/"])?;
    Ok(())
}
