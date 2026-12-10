Annual hours of work for 14 countries at 13 benchmark years between 1870 and 2000, transcribed from Table 3 of Huberman and Minns (2007). This is a frozen snapshot of the published table, not a current working-hours series.

## What stands out

Annual hours in the Netherlands fell from about 3,300 in 1870 to 1,350 in 2000, a decline of nearly 60%. The table records a decline in every country over those endpoints. The population covered changes across the historical source series, so these are not perfectly comparable measures throughout.

![Annual working hours in 1870 and 2000 for 14 countries](working-hours.svg)

## Data and limits

[Download the CSV](https://datahub.io/core/working-hours-historical/_r/-/data/working-hours.csv). There are 182 observations: 14 countries and 13 benchmark columns. These are selected benchmarks, not observations for every year. Regional aggregates from the source table are excluded.

- `country`: source country label, expanding U.K. and U.S. to United Kingdom and United States.
- `year`: benchmark column label, retained as the country–year key.
- `observation_year`: year represented by the estimate. Spain’s 1938 benchmark refers to 1936; all others equal `year`.
- `annual_working_hours`: hours of work per worker per year, as printed in the table.
- `predicted`: true for the seven italicised 1913 values predicted from 1870–1900 observations: Australia, Belgium, Ireland, Italy, Netherlands, Spain and Switzerland. False means not marked as predicted in this table, rather than a guarantee that the value is directly measured.
- `source`: published table citation.

Before 1950 the estimates concern full-time production workers in non-agricultural activities; the post-1950 series divides total work hours by the number of workers. This source splice matters for comparisons over time. The historical table also should not be read as a claim about today’s borders or workforce.

## Source and licence

Michael Huberman and Chris Minns (2007), *The times they are not changin’: Days and hours of work in Old and New Worlds, 1870–2000*, Explorations in Economic History 44(4), 538–567. [DOI](https://doi.org/10.1016/j.eeh.2007.03.002). [Author-hosted PDF](https://personal.lse.ac.uk/minns/Huberman_Minns_EEH_2007.pdf), Table 3 on printed page 548 (PDF page 11), with definitions in section 2.3.

The paper reserves copyright to Elsevier and grants no open licence here. Our existing PDDL-1.0 label applies to this factual transcription and compilation only; it does not license the paper, its prose, figures or layout. We redistribute the numerical observations, not the paper. Credit Huberman and Minns when reusing the data. [Provenance and source checks](PROVENANCE.md) record the source fingerprint and transformations.

## Reproduce and upkeep

This frozen snapshot needs no scheduled refresh. Node.js 22 or later rebuilds the CSV and chart without network access or dependencies:

```bash
node build.ts
node scripts/check.mjs
node scripts/validate-datapackage.mjs .
```

`python3 process.py` remains a compatibility entry point and calls the same build. There is no live-source fallback or interpolation. Corrections require a new comparison with the published table and independent review. The repository’s path-scoped GitHub workflow checks this subdirectory on pushes and pull requests.
