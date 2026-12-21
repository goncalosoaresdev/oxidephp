use std::env;
use std::path::PathBuf;
use std::process::Command;

fn main() {
    println!("cargo:rerun-if-changed=csrc/sapi_bridge.c");
    println!("cargo:rerun-if-changed=csrc/sapi_bridge.h");
    println!("cargo:rerun-if-env-changed=PHP_CONFIG");
    println!("cargo:rerun-if-env-changed=PHP_LIB_DIR");

    let php_config = env::var("PHP_CONFIG").unwrap_or_else(|_| "php-config".to_string());

    let includes = run_php_config(&php_config, "--includes");
    let prefix = run_php_config(&php_config, "--prefix");
    let ldflags = run_php_config(&php_config, "--ldflags");

    let mut build = cc::Build::new();
    build
        .file("csrc/sapi_bridge.c")
        .include("csrc")
        .flag_if_supported("-O3")
        .flag_if_supported("-Wall")
        .flag_if_supported("-Wno-unused-parameter")
        .flag_if_supported("-Wno-sign-compare");

    if env::var("CARGO_CFG_TARGET_ARCH").as_deref() == Ok("x86_64") {
        build.flag_if_supported("-fno-plt");
    }

    println!("cargo:rerun-if-env-changed=OXIDE_TARGET_CPU");
    if let Ok(target_cpu) = env::var("OXIDE_TARGET_CPU") {
        let cpu = target_cpu.trim();
        if !cpu.is_empty() {
            build.flag_if_supported(&format!("-march={cpu}"));
        }
    }

    for flag in includes.split_whitespace() {
        if let Some(dir) = flag.strip_prefix("-I") {
            build.include(dir);
        } else {
            build.flag(flag);
        }
    }

    build.compile("runtime_php_sapi");

    let lib_dir = env::var("PHP_LIB_DIR").unwrap_or_else(|_| {
        let p = PathBuf::from(prefix.trim()).join("lib");
        p.to_string_lossy().into_owned()
    });

    println!("cargo:rustc-link-search=native={}", lib_dir);
    for flag in ldflags.split_whitespace() {
        if let Some(dir) = flag.strip_prefix("-L") {
            println!("cargo:rustc-link-search=native={}", dir);
        }
    }

    // Link against libphp built with --enable-embed=shared and --enable-zts
    println!("cargo:rustc-link-lib=dylib=php");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir);
}

fn run_php_config(bin: &str, arg: &str) -> String {
    let output = Command::new(bin)
        .arg(arg)
        .output()
        .unwrap_or_else(|e| panic!("Failed to execute `{bin} {arg}`: {e}"));

    if !output.status.success() {
        panic!(
            "`{bin} {arg}` failed with status {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    String::from_utf8(output.stdout).expect("php-config output was not valid UTF-8")
}
