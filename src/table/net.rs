// Copyright (c) 2026 Alejandro Gonzales-Irribarren <alejandrxgzi@gmail.com>
// Distributed under the terms of the Apache License, Version 2.0.

//! The net layer: chains that a net has cut to the parts it uses, and what the net
//! says of each part.

use crate::ChainError;

/// Which chains of a species a table has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Layer {
    /// All chains, whole: `chains.parquet`.
    #[default]
    Chains,
    /// The parts of chains in a net: `net_chains.parquet`. No two of them share a
    /// base of the reference.
    Net,
}

impl Layer {
    /// Name of the file in the folder of a species.
    pub(super) fn file(self) -> &'static str {
        match self {
            Layer::Chains => "chains.parquet",
            Layer::Net => "net_chains.parquet",
        }
    }
}

impl std::fmt::Display for Layer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Layer::Chains => "chains",
            Layer::Net => "net",
        })
    }
}

/// The type of a fill, as `netSyntenic` gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum SynClass {
    /// The net has no types.
    #[default]
    Unknown = 0,
    /// Fills no gap of another chain.
    Top = 1,
    /// On the same sequence of the query as the chain around it, and in the same
    /// direction.
    Syn = 2,
    /// On the same sequence, in the other direction.
    Inv = 3,
    /// On another sequence.
    NonSyn = 4,
}

impl SynClass {
    const ALL: [(SynClass, &'static str); 5] = [
        (SynClass::Unknown, "."),
        (SynClass::Top, "top"),
        (SynClass::Syn, "syn"),
        (SynClass::Inv, "inv"),
        (SynClass::NonSyn, "nonSyn"),
    ];

    /// The class with this number in the column `syn_class`.
    pub fn from_number(number: u8) -> Option<Self> {
        Self::ALL.get(usize::from(number)).map(|(class, _)| *class)
    }

    /// The class of this name in a net file, or of `.`.
    pub fn from_name(name: &str) -> Option<Self> {
        let mut all = Self::ALL.iter();
        all.find(|(_, known)| *known == name)
            .map(|(class, _)| *class)
    }

    /// Its name in a net file; `.` if it is not known.
    pub fn name(self) -> &'static str {
        Self::ALL[self as usize].1
    }
}

/// What a net says of a part of a chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NetInfo {
    /// 1 for a fill at the top of the net, 2 for one in a gap of that, and so on.
    pub net_level: u16,
    pub syn_class: SynClass,
    /// Whether all its blocks lie in the ranges of fills of the same chain in the
    /// reciprocal best net; `None` if nobody has looked.
    pub is_rbest: Option<bool>,
    /// The score of the whole fill, of which this can be a part.
    pub fill_score: i64,
}

/// What a net says of the chains of a file.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NetInfos {
    /// The lines of the net that start with `#`. `netToAxt` passes them on, so they
    /// are in the MAF file too.
    pub comments: Vec<String>,
    /// For each chain its id, so that the caller can compare it, and what the net
    /// says of it.
    pub chains: Vec<(u64, NetInfo)>,
}

/// The first line of the text that [`read_net_info`] reads.
const HEADER: &str = "#chain\tid\tnet_level\tsyn_class\tis_rbest\tfill_score";

/// Reads what a net says of the chains of a file, as `netools subset --net-info`
/// writes it. After the first line come the comments of the net, and then a line
/// for each chain, in their order, with its number from 0, its id, `net_level`,
/// `syn_class` as in net files, `is_rbest` as 1 or 0, and `fill_score`. What is not
/// known is a `.`.
///
/// # Examples
///
/// ```
/// use chaintools::table::{SynClass, read_net_info};
///
/// let text = b"#chain\tid\tnet_level\tsyn_class\tis_rbest\tfill_score\n0\t7\t1\ttop\t1\t9000\n";
/// let (id, info) = read_net_info(text)?.chains[0];
/// assert_eq!((id, info.syn_class), (7, SynClass::Top));
/// # Ok::<(), chaintools::ChainError>(())
/// ```
pub fn read_net_info(text: &[u8]) -> Result<NetInfos, ChainError> {
    let wrong = |line: usize, reason: &str| ChainError::Unsupported {
        msg: format!("net information, line {line}: {reason}").into(),
    };
    let text = std::str::from_utf8(text).map_err(|_| wrong(1, "the text is no UTF-8"))?;
    let Some(rows) = text
        .strip_prefix(HEADER)
        .and_then(|rows| rows.strip_prefix('\n'))
    else {
        return Err(wrong(1, &format!("it has to be {HEADER:?}")));
    };
    let count = rows.bytes().filter(|&byte| byte == b'\n').count();
    if !rows.is_empty() && !rows.ends_with('\n') {
        return Err(wrong(count + 2, "it is cut off"));
    }
    let comments: Vec<String> = rows
        .split_inclusive('\n')
        .take_while(|line| line.starts_with('#'))
        .map(|line| line.trim_end_matches('\n').to_owned())
        .collect();
    let mut all = Vec::with_capacity(count - comments.len());
    for (n, line) in rows.lines().skip(comments.len()).enumerate() {
        let fields: Vec<&str> = line.split('\t').collect();
        let parsed = || {
            let [chain, id, level, class, rbest, score] = fields[..] else {
                return Err("it does not have 6 fields");
            };
            if chain.parse() != Ok(n) {
                return Err("the chains are not numbered from 0 on");
            }
            let info = NetInfo {
                net_level: level
                    .parse()
                    .ok()
                    .filter(|&level| level > 0)
                    .ok_or("net_level is no number from 1 to 65535")?,
                syn_class: SynClass::from_name(class)
                    .ok_or("syn_class is not top, syn, inv, nonSyn or .")?,
                is_rbest: match rbest {
                    "1" => Some(true),
                    "0" => Some(false),
                    "." => None,
                    _ => return Err("is_rbest is not 1, 0 or ."),
                },
                fill_score: score.parse().map_err(|_| "fill_score is no number")?,
            };
            Ok((id.parse().map_err(|_| "the id is no number")?, info))
        };
        all.push(parsed().map_err(|reason| wrong(comments.len() + n + 2, reason))?);
    }
    Ok(NetInfos {
        comments,
        chains: all,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(rows: &str) -> Result<Vec<(u64, NetInfo)>, String> {
        let info = read_net_info(format!("{HEADER}\n#one\n## two\n{rows}").as_bytes());
        let info = info.map_err(|error| error.to_string())?;
        assert_eq!(info.comments, ["#one", "## two"]);
        Ok(info.chains)
    }

    #[test]
    fn reads_every_class_and_what_is_not_known() {
        let info = read("0\t9\t1\ttop\t1\t500\n1\t8\t2\t.\t.\t-3\n2\t9\t65535\tnonSyn\t0\t0\n");
        let of = |net_level, syn_class, is_rbest, fill_score| NetInfo {
            net_level,
            syn_class,
            is_rbest,
            fill_score,
        };
        assert_eq!(
            info.unwrap(),
            [
                (9, of(1, SynClass::Top, Some(true), 500)),
                (8, of(2, SynClass::Unknown, None, -3)),
                (9, of(u16::MAX, SynClass::NonSyn, Some(false), 0)),
            ]
        );
        assert_eq!(read("").unwrap(), []);
        for (n, (class, name)) in SynClass::ALL.into_iter().enumerate() {
            assert_eq!(class as usize, n);
            assert_eq!(SynClass::from_number(n as u8), Some(class));
            assert_eq!(
                (SynClass::from_name(name), class.name()),
                (Some(class), name)
            );
        }
        assert_eq!(SynClass::from_number(5), None);
    }

    #[test]
    fn a_wrong_line_is_an_error_with_its_number() {
        // `read` puts three lines before them.
        for (rows, wanted) in [
            ("0\t9\t1\ttop\t1\t500", "line 4: it is cut off"),
            ("0\t9\t1\ttop\t1\t500\n1\t9\t1", "line 5: it is cut off"),
            (
                "1\t9\t1\ttop\t1\t500\n",
                "line 4: the chains are not numbered",
            ),
            ("0\t9\t1\ttop\t500\n", "6 fields"),
            ("0\t9\t0\ttop\t1\t500\n", "net_level"),
            ("0\t9\t65536\ttop\t1\t500\n", "net_level"),
            ("0\t9\t1\tTop\t1\t500\n", "syn_class"),
            ("0\t9\t1\ttop\t2\t500\n", "is_rbest"),
            ("0\t9\t1\ttop\t1\tx\n", "fill_score"),
            ("0\t-9\t1\ttop\t1\t500\n", "id"),
            ("\n", "6 fields"),
        ] {
            let said = read(rows).unwrap_err();
            assert!(said.contains(wanted), "{rows:?}: {said}");
        }
        for text in ["", "0\t9\t1\ttop\t1\t500\n", HEADER] {
            assert!(read_net_info(text.as_bytes()).is_err(), "{text:?}");
        }
    }
}
