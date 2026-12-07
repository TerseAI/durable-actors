use super::*;

#[test]
fn reads_options_from_the_kernel_command_line() {
    let options =
        boot_options("console=ttyS0 ro quiet fc_dns=169.254.169.254 fc_cp=http://10.0.0.2:7100");
    assert_eq!(options["fc_dns"], "169.254.169.254");
    assert_eq!(options["fc_cp"], "http://10.0.0.2:7100");
    assert!(!options.contains_key("ro"));
}

#[test]
fn names_why_the_host_stopped() {
    assert_eq!(exit_reason(0, false), "idle");
    assert_eq!(exit_reason(-9, false), "failed:-9");
    assert_eq!(exit_reason(0, true), "out_of_memory");
}

#[test]
fn decodes_entropy() {
    assert_eq!(decode_hex("00ff10").unwrap(), vec![0, 255, 16]);
    assert!(decode_hex("abc").is_err());
}
