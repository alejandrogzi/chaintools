# A net, and the MAF that the UCSC programs make of it

`in.chain` and the two genomes are random: 60 chains, five reference and five query
sequences, soft-masked bases and runs of N, both strands, gaps on one and on both
sides, and a few comment lines. Nothing in them is real. The other files are what the programs of
<https://hgdownload.soe.ucsc.edu/admin/exe/linux.x86_64/> made of them:

```bash
chainNet -minSpace=1 -minScore=0 in.chain r.sizes q.sizes raw.net q.raw.net
netSyntenic raw.net syntenic.net
# noted.net is syntenic.net with more comment lines, some between its fills
netChainSubset -splitOnInsert noted.net in.chain net.chain
netToAxt noted.net in.chain r.2bit q.2bit net.axt
axtSort net.axt net.sorted.axt
axtToMaf -tPrefix=ref. -qPrefix=qry. net.sorted.axt r.sizes q.sizes net.maf
```

`net.tsv` has the comments of `noted.net`, and what it says of each chain in
`net.chain`. `netools subset
--split-on-insert --rbest-net rbest.net --net-info net.tsv` wrote it, with the net
that the commands of `doRecipBest.pl` make of the same chains.

`ties.chain` has the first 20 chains of `in.chain`, each followed by its first block as
a chain of its own, so that alignments begin at the same place. The last chain has
blocks of 0 bases, so that two of its alignments have bases on one side alone:

```bash
chainToAxt -maxGap=100 ties.chain r.2bit q.2bit stdout | axtSort stdin stdout |
  axtToMaf -tPrefix=ref. -qPrefix=qry. stdin r.sizes q.sizes ties.maf
```
