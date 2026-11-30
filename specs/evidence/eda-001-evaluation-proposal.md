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

## Timing, calibration, and gates

- Set the feature warm-up to at least the longest approved lookback. Prove coverage throughout that lookback. Each rolling issue uses information available at its cutoff. Apply the same issue-date eligibility and boundaries to every model. Purge examples when their horizon crosses a split or fold boundary and keep training, calibration, and evaluation inputs separate by time.
- Define minimum positives, negatives, independent time blocks, and the minimum accepted support per horizon and magnitude configuration using development evidence and the desired uncertainty precision. Estimate uncertainty with temporal blocks that account for overlapping horizons and evaluate spatial grouping for correlated neighboring cells. Raw daily cell-window counts do not measure independent sample size.
- Test the Poisson baseline against absolute calibration and coverage requirements. Pre-register Brier score, log loss, calibration reliability criteria, and uncertainty calculations. A challenger needs approved Brier skill improvement against the baseline in validation and the independent test and must stay inside the approved calibration and log-loss tolerances.
- Before test access, record the chosen resolution and geometry versions, coverage and completeness method, feature lookbacks and thresholds, rolling-origin dates, block length, sample floors, calibration procedure and tolerances, and absolute and relative promotion thresholds. These numerical fields and the selected H3 resolution are pending the full development study and human approval.
