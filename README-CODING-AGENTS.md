# SeismoScope v1.0 — coding agent kit

This is an overlay for the existing SeismoScope Phase 1 repository, not a new application and not a replacement for existing source code. Extract into the repository root after reviewing any name conflicts. It includes the original frozen specs unchanged, agent rules, 19 detailed sequential tickets and prompts. No implementation changes or cloud actions were performed in preparing this kit.

1. Open the existing Phase 1 repository in VS Code or your terminal. If starting from scratch, extract the earlier `seismoscope-phase1.zip` first.
2. Copy this kit's files into that repository root (review existing `AGENTS.md`, `CLAUDE.md`, `specs/` if present; do not blindly overwrite user modifications).
3. Start Claude Code or Codex in the root. Give it `prompts/START-ING-001.md` as the task. The agent should read the files directly.
4. Review its changes using `prompts/REVIEW.md`, ideally in a fresh session. Fix findings and rerun checks. Only after acceptance, update `tickets/STATUS.md` and assign the next ticket with `prompts/IMPLEMENT-TICKET.md`.
5. No paid Azure provisioning until an explicit cost estimate and approval (AZ-001). The live small USGS test is permitted by the assigned ticket if network is available. Full historical backfill requires separate permission.

The initial three mock tests reported in the prior phase are historical prototype evidence, not proof of v1 compliance. All new tickets are unimplemented. Power BI Desktop report creation and Azure/Databricks integration may require manual steps and authenticated user access; mark them honestly. The target architecture and thresholds are not changed by this kit.
