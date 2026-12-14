# 4. Community engagement

**Our Piazza post:** https://piazza.com/class/mtjky38bxxi60o/post/1207, "Final Project: Surge-Proof Clinic Appointment Booking (Experiments Report)", posted by Milena Perez-Gerus in the project folder with the experiments report ([`3-experiments-report.pdf`](3-experiments-report.pdf)) and a link to this repository.

The post, as published:

---

Hi everyone. Here is the experiments report for our final project.

Members: Khush Patel, Milena Perez-Gerus, Nishit Arvindbhai Chaudhary, and Divyam Chiragkumar Patel

We built a clinic appointment booking service that has to survive a vaccine-release-style rush. It has to stay up, never give one slot to two patients, and not reward the fastest connection. Six experiments test scale-out (E1), double-booking under contention (E2), cache freshness (E3), a flash crowd with autoscaling vs. a waiting room (E4), failures mid-rush (E5), and our own Raft store vs. DynamoDB and Aurora (E6).

Report: 3-experiments-report.pdf

Code: https://github.com/kmpat339/surge-proof-clinic-booking

Three projects that are most similar to ours:

### 1. Course Registration System ([@1198](https://piazza.com/class/mtjky38bxxi60o/post/1198))

- **Similar:** Their last-seat race is our last-slot race. Both teams compared naive, locking and atomic check-and-claim (their single SQL statement is our conditional write), and in both, only naive overbooked. Both also tested cache freshness with a TTL.
- **Different:** They use PostgreSQL, so their throughput peaked at 2 app instances, limited by the shared database. Our limit was the small booking servers: we scaled 7.0× on 8 servers, and DynamoDB never throttled.
- **What we learned:** Their cache-invalidation-on-write test had no stale counts across 309 writes. That's the variant we dropped from E3 and would add next.

### 2. TIDE: Raft-coordinated control plane for LLM Inference ([@1203](https://piazza.com/class/mtjky38bxxi60o/post/1203))

- **Similar:** Both keep replicated state in a 3-node Raft cluster, kill the leader under load, and check safety after every run. Both also reject overload immediately instead of queueing it.
- **Different:** TIDE keeps Raft off the data path, so a leader kill failed no requests. In our Raft store every booking goes through the log, so a leader kill pauses writes for 0.2–1.7 s, in exchange for every booking being replicated.
- **What we learned:** Their dead replica that looked idle and attracted more traffic matches our E5 frozen server, which kept receiving requests until the health check noticed. Both point to faster health checks.

### 3. Virtual Waiting Room ([@1201](https://piazza.com/class/mtjky38bxxi60o/post/1201))

- **Similar:** Both put a virtual waiting room in front of a booking site during a rush, keep admission state in Redis, run on ECS Fargate with Terraform, and stop parts of the system under load while checking a safety rule.
- **Different:** They admit users first-come, first-served and measured fairness (one user lost up to 811 places in a spike). Ours admits in random order, and we didn't measure fairness. Their gateways are separate from the booking site, while our /join and /status ran on the booking task itself, so the entry point became our bottleneck: 39% of joins timed out at the start of the spike.
- **What we learned:** Their separate gateway tier is the fix our E4 pointed to, and their formula, places lost ≈ path delay × arrival rate, gives us a way to measure the fairness we skipped. Their mock site never failed, so they couldn't show what the room prevents; in our run without a waiting room, slot lists slowed to 1.1 s.
