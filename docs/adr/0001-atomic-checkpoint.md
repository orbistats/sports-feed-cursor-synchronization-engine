# ADR 0001: Commit cursor with state
**Decision:** one transaction for data and cursor. **Why:** separate writes allow loss or duplication. **Cost:** state and checkpoint must share a database.
