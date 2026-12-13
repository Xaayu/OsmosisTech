fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::compile_protos("../../proto/symbion.proto")?;
    println!("cargo:rerun-if-changed=../../proto/symbion.proto");
    Ok(())
}
