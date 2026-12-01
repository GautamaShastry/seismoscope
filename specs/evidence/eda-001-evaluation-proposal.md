# EDA-001 evaluation proposal

Status is draft. The purpose is to pre-register the experiment before test-period data is opened. Final parameter values and training authorization require human review with the measured development profile.

## Dataset and splits

| Period | UTC occurrence range | Planned use |
|---|---|---|
| Training | January 1, 2000 to January 1, 2019, end exclusive | Fit candidate models and estimate model and completeness parameters using historical cutoffs. |
| Validation | January 1, 2019 to January 1, 2023, end exclusive | Compare candidates and calibrate using chronological rolling origins. Finalize the resolution, comparator, support thresholds, and promotion criteria here. |
| Reserved test | January 1, 2023 to January 1, 2026, end exclusive | Evaluate the locked protocol after approval. The development profiler refuses manifests intersecting this period. |

Use the study rectangle and verified versioned manifest inputs. Every comparison must use the same active Silver population and versions of the reference geography. Current historical backfills contain the revised catalog available at retrieval time. Prospective as-known inputs need archived observation versions and a separate evaluation.

## Completeness and spatial support

1. Reconcile acquisition intervals and profile the magnitude-frequency distribution by resolved region, period, and magnitude type. Review record rejections, missing magnitudes, and changes in reporting. A fetched day certifies acquisition scope only. Estimate minimum completeness magnitude from sufficiently populated development strata and report sensitivity to the estimation method, changes in catalog reporting, and the acquisition floor. [Wiemer and Wyss, 2000](https://doi.org/10.1785/0119990114)
2. Compare H3 resolution 3, 4, and 5 under the same coverage, horizon, and threshold. Compare the fraction and geographic distribution of cells with both label classes in the development splits, the number of nonoverlapping time blocks, and stability across folds. Include zero-event cells in the denominator. Candidate preference is the finest grid meeting the approved support and stability criteria, with coarser candidates available when support is inadequate.
3. Document which region and target combinations meet the proposed requirements. Where evidence is insufficient, preserve the unsupported configuration and its reason. Magnitude and event-count summaries describe the available catalog. They leave unlabeled events and detection uncertainty open.

### Proposed diagnostics and screening rules

- Fit the Gutenberg–Richter magnitude-frequency tail on 0.1-unit magnitude bins, including signed magnitudes in the all-magnitude catalog. Use the observed range within M−10 to M10 for the fit and record any values outside those bounds. Consider candidate cutoffs through M5. Require at least 100 tail events and five occupied bins. Compute the first cutoff with R95 fit and report R90 and the modal-bin maximum-curvature estimate as sensitivities. R90 and R95 are fit percentages. Separate results by year, broad region, year and region jointly, and split by region and magnitude type. Sparse strata and disagreements between diagnostics remain unresolved. A fitted tail does not certify detection coverage for a particular H3 cell. [Wiemer and Wyss](https://doi.org/10.1785/0119990114) · [Mignan and Woessner](https://www.research-collection.ethz.ch/items/22ebd106-85a3-4f9e-bb54-31f1d0f5ba63)
- Screen each H3 cell and target on development data with 365 days of contiguous verified feature history. Anchor issue windows at the split start on a stride equal to the target horizon. Require 45 known labels and at least five of each class in both splits. A window with a known qualifying event is positive. An otherwise negative window with a missing-magnitude event is unknown. Report unknowns and retain zero-event cells in all denominators.
- Compare clipped study area passing the screen for each target at resolutions 3–5. A candidate grid is the finest grid retaining at least 90% of the best grid's area for every target with any screened area. If no grid meets that rule, return an unresolved selection and review the tradeoffs using development data. Report how many screened cells still show both classes in each purged validation year. For evaluation, require at least 20 nonoverlapping temporal blocks across the combined validation folds and separately across the holdout, and at least five known labels of each class per scored cell. For any whole-study interpretation, propose at least 10% of clipped area and disclose the geographic distribution. Annual targets cannot meet the time-block floor under the current split lengths and stay unsupported.

## Timing, calibration, and gates

- Set the feature warm-up to at least the longest approved lookback. Prove coverage throughout that lookback. Each rolling issue uses information available at its cutoff. Apply the same issue-date eligibility and boundaries to every model. Purge examples when their horizon crosses a split or fold boundary and keep training, calibration, and evaluation inputs separate by time.
- Define minimum positives, negatives, independent time blocks, and the minimum accepted support per horizon and magnitude configuration using development evidence and the desired uncertainty precision. Estimate uncertainty with temporal blocks that account for overlapping horizons and evaluate spatial grouping for correlated neighboring cells. Raw daily cell-window counts do not measure independent sample size.
- Test the Poisson baseline against absolute calibration and coverage requirements. Pre-register Brier score, log loss, calibration reliability criteria, and uncertainty calculations. A challenger needs approved Brier skill improvement against the baseline in validation and the independent test and must stay inside the approved calibration and log-loss tolerances.
- Before test access, record the chosen resolution and geometry versions, coverage and completeness method, feature lookbacks and thresholds, rolling-origin dates, block length, sample floors, calibration procedure and tolerances, and absolute and relative promotion thresholds. These numerical fields and the selected H3 resolution are pending the full development study and human approval.

### Proposed evaluation protocol

- Use expanding January 1 origins for 2019–2022 and a disjoint held-out evaluation from 2023–2025. Compute 7-, 30-, and 365-day historical features on verified observations before each cutoff. Allow the lookback to cross a split boundary within verified history. Purge labels whose right endpoint is at or beyond a fold boundary. Fit an intercept-only adjustment to challenger log odds using purged chronological out-of-fold predictions in 2015–2018 initially and using only matured earlier folds at later origins. Require both classes in the calibration input. Freeze target eligibility, preprocessing and one challenger per target before test access.
- Keep an independently fitted Poisson baseline per cell and threshold. Estimate the training event rate with observed eligible exposure. The proposed smoothing prior uses 365 exposure days and a mean rate equal to the pooled training events per square-kilometer-day multiplied by that cell's clipped area. Use equal evaluation rows across contenders. An unsupported rate or disagreement under plausible assignments of unknown labels results in null support pending review.
- Score Brier loss, log loss and absolute calibration on daily eligible rows. For log loss clip probabilities to `[0.000001, 0.999999]`. Use 2,000 seeded paired temporal block resamples with length `max(28 days, horizon)`, retaining all cells for each sampled block. Check sensitivity with doubled blocks and omitted broad regions. Unknown labels receive prevalence bounds and paired-loss sensitivity under both labels. Also check the fitted features and rates that could change under the same unknown events. [Proper scoring rules](https://doi.org/10.1198/016214506000001437)

| Proposed gate for each claimed target | Validation and independent test requirement |
|---|---|
| Baseline and challenger absolute calibration | Observed-to-expected positive ratio between 0.80 and 1.25 with the blocked 95% interval within [2/3, 1.50]. |
| Reliability | Using probability bands [0, .01), [.01, .05), [.05, .10), [.10, .25), [.25, .50), [.50, 1], require the weighted average absolute calibration error divided by observed prevalence to be at most 0.25, with an upper 95% bound at most 0.50. Inadequate class counts leave the target unsupported. |
| Challenger promotion | Brier skill at least 0.02 above the Poisson baseline, with paired lower 95% bound greater than zero. The paired upper 95% bound on relative log-loss deterioration is at most 1%, and on normalized reliability-error deterioration at most 0.25. |
| Release | Finite bounded probabilities, verified lineage, and monotonicity across thresholds and horizons. Suppress unsupported or inconsistent probabilities. |

These thresholds are policy proposals for owner review. They express the evidence required for release and are not observed model performance.

## Recommendation from the measured development run

Use H3 resolution 3 for the first catalog-only retrospective experiments. Start with M4+ at seven days, then apply the same protocol at 30 days if the purged, completeness-qualified cell mask passes the sample gates. Their measured screens cover six and five cells. Treat the one screened M5+ seven-day cell as exploratory. M5+ at 30 days and both annual targets have no screened cells. The best result covers 6.950% of the rectangle, below the proposed 10% whole-study interpretation requirement. Forecast support remains local to individually qualified cells. [Development study evidence](../../tickets/evidence/EDA-001.md)

Use M3.0 as the initial candidate acquisition-independent cutoff for recent seismicity features in land cells, since resolved annual land R95 cutoffs reached M2.9. Apply a higher threshold locally, or suppress the configuration, when type-specific, temporal, and cell-level evidence is unresolved. Compare M3.5 and M4.0 feature thresholds on development data and quantify the change when missing magnitudes could enter the features. Offshore cells require separate completeness evidence. The descriptive R95 screen alone does not establish coverage. Freeze any qualified feature cutoff and support mask before held-out access.
