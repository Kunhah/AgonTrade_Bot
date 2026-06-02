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
    {
        build_gpu_kernel(&manifest_dir, "monte_carlo.cu", "monte_carlo.ptx")?;
        build_gpu_kernel(&manifest_dir, "walk_forward_backtest.cu", "walk_forward_backtest.ptx")?;
    }

    Ok(())
}

#[cfg(feature = "gpu")]
fn build_gpu_kernel(
    manifest_dir: &std::path::Path,
    cu_filename: &str,
    ptx_filename: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    use std::process::Command;

    let out_dir = env::var("OUT_DIR")?;
    let kernel_src = manifest_dir.join("kernels").join(cu_filename);
    let kernel_ptx = PathBuf::from(&out_dir).join(ptx_filename);

    println!("cargo:rerun-if-changed={}", kernel_src.display());

    let nvcc = env::var("NVCC").unwrap_or_else(|_| "nvcc".to_string());
    let arch = env::var("CUDA_ARCH").unwrap_or_else(|_| "sm_70".to_string());
    // CUDA toolkits lag the host compiler by ~12 months. On systems where
    // `gcc` is too new for nvcc to parse, set `CUDA_HOST_CCBIN=gcc-15` (or
    // wherever an older gcc lives). On Arch right now, gcc-15 works with
    // CUDA 13.x; the unversioned `gcc` is gcc-16 which CUDA can't yet parse.
    let host_ccbin = env::var("CUDA_HOST_CCBIN").ok();

    let mut nvcc_args: Vec<String> = vec![
        "-ptx".into(),
        "-O3".into(),
        "-arch".into(),
        arch.clone(),
    ];
    if let Some(ccbin) = host_ccbin.as_deref() {
        nvcc_args.push("-ccbin".into());
        nvcc_args.push(ccbin.into());
    }
    nvcc_args.push("-o".into());
    nvcc_args.push(kernel_ptx.to_string_lossy().into_owned());
    nvcc_args.push(kernel_src.to_string_lossy().into_owned());

    let status = Command::new(&nvcc)
        .args(&nvcc_args)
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
