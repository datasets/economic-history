## Frozen source

Retrieved 2026-12-10 from https://personal.lse.ac.uk/minns/Huberman_Minns_EEH_2007.pdf. DOI: https://doi.org/10.1016/j.eeh.2007.03.002. Table 3, printed page 548 / PDF page 11. Section 2.3 on printed page 547 explains the source-series splice.

Full PDF SHA-256: `970082648a0d4150c3096d7ba9c92a1b6753f915ad7d2f6d16fc07e906f0214f`. The full paper is deliberately not redistributed.

`archive/table-3.csv` is the country rows only, extracted with Poppler `pdftotext -f 11 -l 11 -layout` and compared with a rendered page. Its SHA-256 is `e4a72b073fc7272a4b41c40443def16683da97cf65aee9ed06691e5da6cbaf98`. It holds 14 country rows × 13 numeric columns. Aggregate rows and paper prose are excluded.

## Transformations and qualifications

Unpivot the 13 benchmark columns into one row per country–benchmark pair; expand U.K./U.S. country labels; preserve all 182 integer hour values unchanged. Keep the table’s 1938 label for Spain but set `observation_year=1936`, following its note. Preserve the seven italicised 1913 predictions in a boolean flag: Australia, Belgium, Ireland, Italy, Netherlands, Spain and Switzerland. The other cells are not asserted to be direct measurements.

The earlier historical series covers full-time production workers outside agriculture; from 1950 the paper uses total work hours per worker from the 2005 GGDC Total Economy Database. Values are historical published estimates, not revisions from a modern API. The chart compares table endpoints and does not imply a continuous annual series.

## Repair evidence

The previous package contained 180 values with unsupported benchmarks and a nonexistent DOI. It did not reproduce Table 3. Source spot checks: Belgium 1870 = 3483; Canada 1870 = 2845; U.S. 1870 = 3096; Netherlands 2000 = 1352. The complete 182-value comparison used the PDF extraction independently of the generated long CSV. The citation is Explorations in Economic History 44(4), 538–567, not European Review of Economic History.

Copyright remains with the paper’s rights holder. PDDL-1.0 is our dedication for this factual compilation, not a claim that the source paper granted it.
