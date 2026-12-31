fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/gog.protocols.pb.proto",
        "proto/galaxy.protocols.communication_service.proto",
        "proto/galaxy.protocols.webbroker_service.proto",
        "proto/galaxy.protocols.overlay_for_peer.proto",
    ];
    for proto in &protos {
        println!("cargo:rerun-if-changed={proto}");
    }
    prost_build::compile_protos(&protos, &["proto/"])?;
    Ok(())
}
