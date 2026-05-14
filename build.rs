use std::env;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let proto_root = manifest_dir.join("proto");
    let proto_file = proto_root.join("epochalquant_bot.proto");

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[proto_file], &[proto_root])?;

    #[cfg(feature = "gpu")]
    build_gpu_kernel(&manifest_dir)?;

    Ok(())
}

#[cfg(feature = "gpu")]
fn build_gpu_kernel(manifest_dir: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    use std::process::Command;

    let out_dir = env::var("OUT_DIR")?;
    let kernel_src = manifest_dir.join("kernels").join("monte_carlo.cu");
    let kernel_ptx = PathBuf::from(&out_dir).join("monte_carlo.ptx");

    println!("cargo:rerun-if-changed={}", kernel_src.display());

    let nvcc = env::var("NVCC").unwrap_or_else(|_| "nvcc".to_string());
    let arch = env::var("CUDA_ARCH").unwrap_or_else(|_| "sm_70".to_string());

    let status = Command::new(&nvcc)
        .args([
            "-ptx",
            "-O3",
            "-arch",
            &arch,
            "-o",
            kernel_ptx.to_str().ok_or("invalid OUT_DIR path")?,
            kernel_src.to_str().ok_or("invalid kernel path")?,
        ])
        .status()
        .map_err(|e| {
            format!(
                "failed to invoke `{nvcc}` — install the CUDA toolkit and ensure nvcc is on PATH, or set NVCC=/path/to/nvcc. underlying error: {e}"
            )
        })?;

    if !status.success() {
        return Err(format!(
            "nvcc exited with status {status:?} while compiling {}",
            kernel_src.display()
        )
        .into());
    }

    Ok(())
}
