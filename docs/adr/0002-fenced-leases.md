# ADR 0002: Fencing tokens
**Decision:** every new lease gets a larger token, checked at commit. **Why:** expiry alone does not stop a paused worker. **Cost:** one extra read per commit.
