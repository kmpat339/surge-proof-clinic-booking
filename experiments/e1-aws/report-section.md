## 2. E1: Scale-out

**Purpose and tradeoff** When a rush comes, the simplest fix is more booking servers. E1 asks how far that goes: does throughput grow in proportion from 1 to 2, 4 and 8 servers, and what runs out first? The tradeoff is cost against capacity. Each server adds the same CPU, but the gain per server can shrink if a shared part (the load balancer or the database) becomes the limit.

**Setup** Booking servers ran on ECS Fargate (0.25 vCPU, 512 MB) behind the ALB, with autoscaling and the slot-list cache off, and DynamoDB on-demand with conditional-write holds. Locust ran inside AWS on one 4 vCPU task, which never reached its own CPU limit. Each patient made about one request per second. We ran a step test: start at 50 patients per server and add 50 per server every 60 s, until p95 latency passed 500 ms or errors passed 1%. Max sustainable throughput is the best step that met both. We used two workloads. Spread: patients book across many clinics (50k to 200k open slots). Concentrated: every patient goes after the same 50 slots at one clinic. Every setting ran 3 times (24 runs) and we report the median. After each run the check script compared every patient's answers with the table. CloudWatch gave booking CPU and DynamoDB throttles.

**Results**

[Figure 1: results/e1/e1_fig1_throughput.png]

Figure 1: Max sustainable throughput vs. booking servers, median of 3 runs (band = min to max), with the ideal linear line from the 1-server result. Spread stays close to linear up to 8 servers. Concentrated starts higher but falls further below its line at 8.

* Spread: 325, 724, 1,164 and 2,266 req/s on 1, 2, 4 and 8 servers, so 8 servers gave 7.0× (87% efficiency).
* Concentrated: 503, 874, 1,725 and 2,766 req/s, so 8 servers gave 5.5× (69% efficiency).
* At every max step the booking servers ran at 90 to 100% CPU. DynamoDB throttled 0 requests in all 24 runs, even with up to 132,000 failed conditional writes per run in the concentrated workload.
* Past the max, throughput collapsed instead of levelling off. 8 servers, concentrated: 2,766 req/s at 2,800 patients, then 1,774 req/s with a p95 of 7.5 s at 3,200.
* 0 double-booked slots and 0 lost bookings in all 24 runs, up to 49,064 confirmed bookings in one run.

**Analysis** The booking servers are the bottleneck. Each 0.25 vCPU task saturates at roughly 300 to 500 req/s, and DynamoDB had plenty of capacity left, so adding servers adds capacity almost one for one for spread traffic. Concentrated traffic is cheaper per request at first, because most holds end in a fast "slot taken", but it gained less from each added server. It was not DynamoDB throttling, so the loss comes from the servers and the load balancer side. The collapse past the max matters for a real rush. Once a server is saturated, requests queue, time out and are retried, so going slightly over capacity costs a third of the throughput. That is why E4 tests a waiting room in front of the servers instead of relying only on adding them. The conditional write kept every slot with exactly one patient at every scale, so scaling out did not cost correctness.

**Limitations** Each step is a fixed number of patients, so the max lands on whole steps, and runs of one setting differed by up to one step (8-server spread: 1,976 to 2,336 req/s). The 1-server spread baseline was noisy (199 to 367 req/s), which puts the 2-server spread efficiency above 100%. Steps were 60 s, not the 5-minute steady load first planned. We stopped at 8 servers, so we did not find where DynamoDB or the ALB would become the limit. We also did not measure per-server CPU, so the reason concentrated scales worse is not fully explained.
