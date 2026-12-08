use super::*;

#[test]
fn reads_a_line_of_meminfo() {
    let memory =
        "MemTotal:       65843088 kB\nMemFree:          123 kB\nMemAvailable:   31457280 kB\n";
    assert_eq!(kib(memory, "MemTotal"), Some(65_843_088));
    assert_eq!(kib(memory, "MemAvailable"), Some(31_457_280));
    assert_eq!(kib(memory, "HugePages_Total"), None);
}
