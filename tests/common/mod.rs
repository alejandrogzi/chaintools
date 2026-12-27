// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! A folder to run `chaintools` in.
#![allow(dead_code)]

use std::fs::{self, File};
use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use chaintools::io::pack::{Format, reader};

pub struct Dir(pub PathBuf);

impl Dir {
    pub fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("chaintools-{name}-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    /// Runs `chaintools` in this folder.
    pub fn run(&self, args: &str, stdin: Option<&str>) -> Output {
        let stdin = stdin.map_or(Stdio::null(), |name| {
            File::open(self.0.join(name)).unwrap().into()
        });
        Command::new(env!("CARGO_BIN_EXE_chaintools"))
            .args(["--level", "warn"])
            .args(args.split(' '))
            .current_dir(&self.0)
            .stdin(stdin)
            .output()
            .unwrap()
    }

    pub fn done(&self, args: &str, stdin: Option<&str>) -> Vec<u8> {
        let output = self.run(args, stdin);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{args}: {error}");
        output.stdout
    }

    pub fn error(&self, args: &str, stdin: Option<&str>) -> String {
        let output = self.run(args, stdin);
        assert!(!output.status.success(), "{args} has to fail");
        String::from_utf8_lossy(&output.stderr).into_owned()
    }

    /// Format and text of a file.
    pub fn text(&self, name: &str) -> (Format, Vec<u8>) {
        let mut text = Vec::new();
        let (format, mut file) = reader(File::open(self.0.join(name)).unwrap(), 2).unwrap();
        file.read_to_end(&mut text).unwrap();
        (format, text)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
