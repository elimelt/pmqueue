#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| pmqueue::internals::fuzz::crashes(data));
