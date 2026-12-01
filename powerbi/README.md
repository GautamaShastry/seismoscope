# SeismoScope Power BI project

The source is the editable [Power BI Project](SeismoScope.pbip). It contains a local Import semantic model and five report pages. The verified development pilot used here covers December 2022 UTC. Coverage and the release identifier are displayed in Overview.

## Open a local release

Run the export from the repository root with the project and the `geo` extra installed. Use a new private output directory under `data/`.

```powershell
python -m scripts.export_powerbi --snapshot-root data/a19 --batch-id fe170800c40a44de94591bdfd2080515 --reference-root data/reference/dbx-003 --output data/powerbi-dec2022
```

Open `data/powerbi-dec2022/SeismoScope.pbip` in Power BI Desktop and refresh the Import model. The exporter binds `LocalDataRoot` to the exported CSV folder. If you move the generated project, update that parameter to its new absolute `tables` path. Preserve the report and semantic model folders together. The export contains local data and should stay out of Git.

The exporter verifies the committed all-magnitude development manifest before opening its leaves. It uses the existing Bronze, Silver, and Gold paths, then independently reconciles the fact and both Gold regional views in SQLite in memory. `export.json` records the manifest digest, the selected release, geographic versions, reconciliation counts and CSV digests. The local exporter is intended for bounded snapshots. [Power BI Projects](https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview) · [Enhanced report format](https://learn.microsoft.com/en-us/power-bi/developer/embedded/projects-enhanced-report-format)

## Model and pages

| Table | Grain and role |
|---|---|
| Earthquakes | One active canonical event in one Gold release |
| Calendar | One UTC occurrence date in the verified acquisition span |
| Revision Calendar | One observed source-update date, independent of occurrence |
| Regions | One California county FIPS or explicit offshore/outside bucket |
| Cells | One eligible H3 cell for the exported release |
| Release | One release, with source batch and coverage. Refresh UTC is captured on Import. |
| Forecasts | Empty typed import for validated probability rows |

Historical dimensions filter the event fact with single-direction, one-to-many relationships. Use Calendar for occurrence and Revision Calendar for source updates. County and H3 activity are separate Gold audit families. The model computes historical totals from the event fact and the geospatial plot uses stored longitude and latitude.

- **Overview** shows event and magnitude counts, occurrence over time, and release metadata.
- **Geospatial** shows the catalog locations and independent county or status counts. Coordinates remain local.
- **Seismic Patterns** shows the magnitude distribution and depth.
- **Forecasts** and **Evaluation** show the validation status pending approved results. The forecast measure returns one stored validated probability only when the region, configuration, issue, model and release identify one row. Other contexts return blank.

Power BI report pages show the verified release separately from its refresh time. A refresh imports the same versioned export until a new release is selected.
