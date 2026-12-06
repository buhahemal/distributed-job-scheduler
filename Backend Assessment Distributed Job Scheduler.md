# Backend Assessment: Distributed Job Scheduler
## 1. Objective
In this Task, you build a backend service that runs background jobs safely when many workers run at the same time. The service is a job scheduler: clients submit jobs, and a pool of workers picks them up and runs them.

The hard part is not the API. The hard part is staying correct when things go wrong: a worker crashes, a worker is slow and wakes up late, two workers grab the same job, one customer floods the queue, or a job depends on another job that fails.

We want to see whether you can build something correct, explain your decisions, and prove that it works with tests. Use any AI tools you like. We read your AI history, so we also see what you questioned and what you fixed.

The requirements say what the system must do, not how. Choosing the how, and defending it, is part of this Task.
## 2. Technology and rules
**Time limit:** 3 hours. Stop at the time you are told and submit what you have. Incomplete but honest is better than unfinished but claimed as done.

**Required:**

- Python 3.11 or newer, with FastAPI for the HTTP API.

- MongoDB as the only database. Use an async driver (Motor or PyMongo async) or a sync driver, but explain your choice.

- Docker and Docker Compose. The whole system must start with one command (see section 7).

- Typed code (type hints) and Pydantic models for request and response bodies.

- pytest for tests.

**Not allowed:** Redis, RabbitMQ, Kafka, Celery, or any ready-made job queue library. MongoDB is your only shared state. The point of this Task is to build the queue logic yourself. You may use normal libraries for other things, such as a cron expression parser.

**Out of scope:** user registration, passwords, login pages, and a frontend. Tenants are identified with a simple API key sent in a header. Seed two or three demo tenants and list their keys in your README.

**Where this brief is silent:** make a reasonable decision and write it under "Assumptions" in your README.

**AI tools:** allowed and expected. You are judged on the result and on how you directed the tool, not on typing speed.
## 3. Words used in this Task
These words appear in every section. Read them first.

| Word | Meaning in this Task |
| --- | --- |
| Tenant | A customer of the scheduler. Each tenant has an API key and can only see its own jobs. |
| Job | One unit of work. It has a type, a JSON payload, a priority, and a run time. |
| Worker | A separate process that claims jobs and runs them. Docker Compose starts 3 workers. |
| Claim | A worker taking a job so that no other worker runs it at the same time. |
| Lease | A claim with an end time. If the worker does not finish or renew in time, the lease expires and the job can be given to another worker. |
| Fencing token | A number that grows each time a job is claimed. Every write from a worker must carry its token. A write with an old token is rejected. |
| Zombie worker | A worker that lost its lease (it was paused, slow, or cut off) but does not know it yet and tries to finish the job. |
| Fair scheduling | A rule so that one busy tenant cannot take all worker time and starve the others. |
| Weight | A number per tenant. A tenant with weight 2 should get about twice the worker time of a tenant with weight 1 when both have work waiting. |
| DAG | Directed acyclic graph. Here: jobs that depend on other jobs, with no loops allowed. |
| Backoff and jitter | Waiting longer after each failed try (backoff), plus a small random amount (jitter) so retries do not all hit at once. |
| Dead-letter queue (DLQ) | The place where a job goes after it fails too many times. An operator can look at it and replay it. |
| Idempotent | Doing the same request twice has the same effect as doing it once. |
## 4. Core requirements
This section describes the basic system. Section 5 adds the hard parts on top.
### 4.1 Tenants and access
- Every API request carries an X-API-Key header. The key identifies one tenant. A missing or wrong key gets 401.

- Seed at least three tenants with different weights (for example 1, 1 and 3) and list their keys in the README.

- A tenant can only see and change its own jobs, schedules and dead-letter entries. Asking for another tenant's job by its id must return 404, the same answer as for an id that does not exist.

- Store API keys hashed, not in plain text.
### 4.2 Jobs
A job has at least these fields: id, tenant, type, payload (JSON, up to 64 KB), priority, status, run time, attempt count, maximum attempts, result or error, and created and updated times.

- **Priority** is a whole number from 0 (lowest) to 9 (highest). Inside one tenant, a higher priority runs first. When priorities are equal, the job that has waited longest runs first.

- **Delayed jobs:** a client can set run_at (a UTC time) or delay_seconds. A job must never start before its run time.

- **Max attempts:** the client can set it from 1 to 10. The default is 3.

- **Job statuses:** blocked (waiting for parent jobs), pending (waiting for its run time, or ready to be claimed), running, succeeded, dead (in the dead-letter queue) and canceled.
### 4.3 API
Use these endpoints, or equivalent ones that you document.

| Endpoint | What it does |
| --- | --- |
| POST /jobs | Create a job. Accepts type, payload, priority, run time, max attempts and a list of parent job ids. Supports an Idempotency-Key header: the same key from the same tenant returns the same job and never creates a second one. |
| GET /jobs/{id} | Show one job with its status, attempts, result or error, and its parents and children. |
| GET /jobs | List the tenant's jobs. Filter by status and type. Use cursor pagination, not page numbers. |
| POST /jobs/{id}/cancel | Cancel a job. See 4.6. |
| POST /schedules | Create a cron schedule (see 4.5). Also GET /schedules and DELETE /schedules/{id}. |
| GET /dlq | List the tenant's dead jobs. |
| POST /dlq/{id}/replay | Put a dead job back as a new attempt cycle (see 5.4). |
| GET /stats | Counts of the tenant's jobs by status. |
| GET /health | Shows that the API and the database connection are up. |
Request bodies are validated. Bad input gets 422 with a clear message. Use correct status codes and one consistent error format.
### 4.4 Workers
A worker is a separate process, not a thread inside the API. It repeats this loop: claim a job, run its handler, then record success or failure. While it runs a job, it renews the lease on a timer (a heartbeat).

- Provide these built-in job types so that tests have something to run: echo (returns its payload), sleep (sleeps for N seconds), fail (always fails) and flaky (fails with a given chance).

- On SIGTERM, a worker stops claiming new jobs and either finishes its current job or gives the lease back cleanly.

- Workers must not need to know about each other. They only share the database.
### 4.5 Cron schedules
A schedule has a 5-field cron expression (UTC), a job template and an on/off switch. Each time the schedule is due, the system creates one job from the template.

- Exactly one job per due time, even though 3 workers are running. Two processes must never both create the job for the same tick.

- If the system was down and ticks were missed, create at most one catch-up job per schedule, not one per missed tick. Write this choice in your README.
### 4.6 Cancel
- Cancelling a pending or blocked job moves it to canceled at once.

- Cancelling a running job marks it as cancel-requested. The worker sees this at its next heartbeat. After that, anything the worker tries to write for this job is rejected, and the final status is canceled.

- Cancelling a job that has already finished returns 409.
## 5. Challenge features
These five features are the core of this Task. Each one describes the behavior we expect, not the method. We test every one of them with our own tests as well as yours.
### 5.1 Lease-based claiming
**What must be true:** two workers can never hold the same job at the same time, even when many workers ask at the same instant.

- Claiming must be one atomic database operation. Do not read a job and then update it in two steps.

- A claim gives the worker a lease. The default lease is 30 seconds. The worker renews it with a heartbeat, about every one third of the lease time. Lease length and heartbeat must be settings, so tests can use short values.

- If a worker dies or stops renewing, the lease expires. After that, another worker can claim the job. Nobody has to run a separate "cleanup" job for this to work, and it must work even when only one worker is left alive.

- Every claim counts as one attempt. A job that keeps killing its workers must end in the dead-letter queue and not loop forever.

- **Clock skew:** worker machines may have clocks that are wrong by up to 60 seconds. All lease decisions (when a lease starts, when it ends, whether it is expired) must use one time source, the database server's time, and never the worker's own clock. A worker may use a monotonic timer to decide that it has run too long.

- When no job is ready, workers must wait with a short random pause and not hammer the database.

**The guarantee you must state in your README:** a job's handler may run more than once (at-least-once), but at most one run can save a result (see 5.2). Explain what this means for people who write handlers.
### 5.2 Fencing tokens
**What must be true:** a worker that lost its lease can never change the job, even if it wakes up late and believes it still owns it.

- Each job has a counter. Each successful claim increases it by one, atomically, and gives the new value to the worker. This value is the fencing token.

- Every later write for the job must include the job id and the token: heartbeat, success, failure, and result. The database update must check the token as part of the same operation. If it does not match, nothing is written and the worker is told it lost the lease.

- A worker that learns it lost the lease must stop work and throw away its result.

- The token only goes up. It is never reused, and it keeps growing after a retry or a replay from the dead-letter queue.

**The case we will test:** worker A claims a job (token 1) and is frozen for longer than the lease. Worker B claims it (token 2) and finishes it. Worker A then wakes up and tries to finish with token 1. The write must be rejected, and the job must still show B's result.
### 5.3 Fair scheduling across tenants
**What must be true:** one busy tenant cannot starve the others.

Example: tenant X submits 100,000 jobs and tenant Y submits 5 jobs a moment later. Y's jobs must start soon, not after all of X's jobs.

- **Shares follow weights.** When several tenants all have ready jobs, worker time is shared in the ratio of their weights. With weights 1, 1 and 3, the tenants should get about 20%, 20% and 60% of the claims. Count each job as one unit of work.

- **Fairness first, priority second.** Choose the tenant by fairness. Then, inside that tenant, choose the job by priority and age. A high priority never lets one tenant jump ahead of other tenants.

- **No wasted capacity.** If only one tenant has ready jobs, that tenant may use every worker.

- **No banked credit.** A tenant that was idle must not come back with a large "saved up" advantage and then block the others. Its position must catch up to the others when it returns.

- **Shared state.** The fairness state must live in MongoDB and be updated atomically, because 3 workers share it. Per-process memory is not allowed for this.

- **Tolerance.** With all tenants backlogged and weights 1, 1 and 3, over 1,000 claims each tenant's share must be within 5 percentage points of its ideal share.

Section 6 asks you to name and justify the algorithm.
### 5.4 Retries, backoff, jitter and the dead-letter queue
**What must be true:** failures are retried in a calm, controlled way, and jobs that cannot succeed end up where a human can find them.

- **When a job fails** (the handler raised an error, the job ran past its time limit, or the lease expired) and attempts are left, it goes back to pending with a new run time.

- **Delay formula:** the delay before attempt N+1 is min(cap, base × 2^(N-1)), then reduced by random jitter so the final delay is between 50% and 100% of that value. Defaults: base 2 seconds, cap 5 minutes. All three must be settings.

- **Permanent errors:** a handler can raise a special PermanentError. The job then goes to the dead-letter queue at once, with no retry.

- **Time limit:** each job has timeout_seconds (default 300). After that, the worker stops renewing the lease and treats the run as failed. This protects against a handler that hangs forever while its heartbeat keeps running.

- **Dead-letter queue:** when attempts run out, the job gets status dead. Keep the last 10 errors with time, worker id, attempt number and message.

- **Replay:** POST /dlq/{id}/replay moves a dead job back to pending with the attempt count reset to 0. History is kept and the fencing token keeps growing. Replaying a job that is not dead returns 409. A replay is safe to repeat: the second call does not create extra work.
### 5.5 Job dependencies (DAG)
**What must be true:** a job runs only after all of its parents have succeeded. The dependency graph can never contain a loop.

- A job can list parent jobs (depends_on). While a parent is not finished, the job is blocked. When the last parent succeeds, the job becomes pending, and its own run_at still applies.

- **Workflows:** provide POST /workflows that accepts many jobs in one request. Jobs refer to each other by local keys. The whole request is all-or-nothing: either every job is created or none is. Limit: 500 jobs per workflow.

- **Cycle detection:** a workflow with a loop (including a job that depends on itself) is rejected with 422. The message must show the loop, for example a -> b -> c -> a. A reference to an unknown key or to another tenant's job is also rejected.

- **Parents finishing at the same time:** if a job has several parents and they finish together on different workers, the child must be unblocked exactly once, never early, and never left blocked forever.

- **When a parent fails or is canceled,** the child's behavior is set per job with on_parent_failure:

  - cancel (default): the child and all of its descendants become canceled. This must work for shapes where one job has two parents, and it must not process the same job twice.

  - hold: the child stays blocked. If the parent is replayed and then succeeds, the child continues.

  - continue: the child runs anyway, as if the parent had succeeded.

- A job that is canceled by cascade records which parent caused it.
## 6. Data structures and algorithms
The data structures and algorithms (DSA) part of this Task is not a separate puzzle. It is part of the system. You must use the three ideas below in real code, and explain them in a short document named DSA.md (or a section of your README).
### 6.1 Picking the next job: heap or index
The scheduler must pick the next ready job quickly, even with millions of jobs stored.

- Choose one design: an in-memory heap (priority queue) that is rebuilt or refilled from the database, or a MongoDB compound index that gives the same order directly.

- Write down the order you use (tenant fairness, then priority, then run time) and the exact index or heap key.

- Give the cost of the three operations: add a job, claim the next job, and reclaim an expired lease. Use big-O, and also say how the cost depends on the number of tenants and the number of waiting jobs.

- Show proof from MongoDB: paste the explain() output for your claim query and show that it uses an index and does not scan the whole collection.

- If you choose an in-memory heap, explain what happens when 3 workers each have their own heap and how you keep them correct.
### 6.2 Topological sort and cycle detection
You need a graph algorithm for POST /workflows and for cascading cancellation.

- Use a topological sort (Kahn's algorithm or depth-first search with colors) to find loops and to report one loop path.

- State the time cost in terms of V (jobs) and E (dependency links).

- For cascading cancel, explain how you avoid visiting the same job twice when it has two parents, and what stops the search from going on forever.

- Explain how you find the children of a job without scanning every job in the database. Name the index.
### 6.3 Fair queueing
Implement and justify one fair queueing algorithm for section 5.3. Good choices are deficit round-robin, or a virtual-time method such as start-time fair queueing. Weighted random choice is not enough on its own, because it is fair only on average and can still starve a tenant for a while.

Your write-up must cover:

- How the algorithm picks the next tenant, with a small worked example using weights 1, 1 and 3.

- Why it gives each tenant a share in proportion to its weight.

- How you stop an idle tenant from saving up credit.

- How the shared state is updated atomically in MongoDB, and what happens when two workers update it at the same time.

- The cost of one scheduling decision when there are T tenants with ready jobs. Can you make it better than O(T)? If you can, say how. If you cannot, say why that is acceptable.
## 7. Docker
Docker is required in this Task, not a bonus. We must be able to start the full system from a clean checkout with one documented command, for example docker compose up --build. Write that command in your README.

**What the command must start:**

- MongoDB. If you use transactions, it must run as a single-node replica set, and your setup must create that replica set by itself.

- The API service (FastAPI), on port 8000, with a health check.

- Three worker containers, each a separate process with its own id. Do not run the workers as threads inside the API container.

- A seed step that runs once and creates the demo tenants and their keys. Running it twice must not create duplicates.

**Rules:**

- The API and workers wait until MongoDB is healthy. They must also retry if MongoDB is briefly unavailable, instead of crashing for good.

- No secrets inside images or committed files. Provide a .env.example with safe placeholder values and explain how to copy it to .env.

- Run the app as a non-root user. Use a small base image and a .dockerignore file.

- Mongo data lives in a named volume, so a restart keeps the data.

- Settings such as lease time, heartbeat, backoff and worker count come from environment variables.

- Document how to run the tests in Docker with one command (see section 8).

- Document how to kill one worker on purpose, for example docker compose kill -s SIGKILL <worker>. We use this to test crash recovery.

**What we check:** a clean clone, the one command, wait until healthy, then use the demo API keys from the README to create a job and see it succeed. If this does not work, the Docker files earn no credit. Docker files that work never make up for missing core features.
## 8. Automated tests
Provide tests that run with one command, for example make test or docker compose run --rm tests. Write the command in your README. The tests must prove that your guarantees hold, not only that the happy path works. We will also run our own tests against your running system, so your API must behave as this brief describes.

**Test rules:**

- Tests use a real MongoDB (the one from Docker Compose, or a throwaway database). Do not mock the database for the concurrency tests, because mocks hide the exact bugs we care about.

- Tests must be repeatable. Avoid long fixed sleeps. Use short lease and backoff settings, and wait for conditions with a timeout.

- Run the concurrency tests many times (for example 20 rounds) so that a rare race has a chance to show.

- Each test has a clear name that says which requirement it proves.

**What the tests must cover:**

| Area | What the test must prove |
| --- | --- |
| Tenant isolation | Tenant A cannot read, cancel, list or replay tenant B's jobs. Guessing B's job id gives 404. A bad key gives 401. |
| Claiming | With 50 concurrent claimers and N jobs, every job is claimed exactly once and none is lost. |
| Lease expiry | A job whose worker stops renewing is claimed again after the lease ends, and not before. |
| Crash recovery | A worker is killed in the middle of a job. The job finishes on another worker and the attempt count is correct. |
| Fencing | A frozen worker wakes up after another worker took over. Its heartbeat, success and failure writes are all rejected. The stored result is the new worker's. |
| Clock skew | A worker with a clock that is 60 seconds fast or slow still follows the database's lease times. |
| Fairness | Weights 1, 1 and 3 with all tenants backlogged give shares within 5 points of 20%, 20% and 60% over 1,000 claims. A late small tenant starts quickly behind a huge backlog. An idle tenant gets no burst advantage. |
| Priority and delay | Higher priority runs first inside a tenant. A delayed job never starts early. |
| Retries | Delays grow as described and stay inside the jitter range and cap. A PermanentError skips retries. |
| Dead-letter queue | A job that runs out of attempts is dead with its error history. Replay works once and a second replay is safe. |
| Idempotency | The same Idempotency-Key sent 20 times at once creates exactly one job. |
| Cron | With 3 workers running, each due tick creates exactly one job. Missed ticks follow the rule in 4.5. |
| DAG | A loop and a self-dependency give 422 with the path. Parents that finish together unblock the child exactly once. |
| Cascade | Failure of a parent follows cancel, hold and continue. A job with two parents is handled once. |
| Cancel | Cancelling a running job blocks any later write by its worker. Cancelling a finished job gives 409. |
**In your README,** list which requirement each test file covers, and say which tests you are not sure are stable.
## 9. Architecture document
Write a document named ARCHITECTURE (a README section or a separate file). Aim for two to three pages with at least one diagram. Write it before or while you build, not after. Answer the questions below in your own words. Short, honest answers are better than long, vague ones.

1. **System parts and flow.** Draw the main parts (API, workers, scheduler loop for cron, MongoDB) and show what happens from the moment a client creates a job until a worker saves its result and the client reads it.

2. **Data model.** Which collections do you have, and what is in each one? Which indexes do you create, and which query does each one serve? How do you keep "find the next job" fast when there are millions of jobs? Where does fairness state live and why?

3. **The claim.** Show the exact database operation that claims a job. Why can two workers not both succeed? What happens if the database operation succeeds but the answer is lost on the network?

4. **Leases and fencing.** Explain the lease timeline: claim, heartbeat, expiry, reclaim. Walk through the zombie worker case step by step. Which writes carry the token and where is it checked?

5. **Time.** Where does every "now" come from? What breaks if a worker's clock is wrong, and how does your design avoid it?

6. **Fairness.** Explain your algorithm in plain words, with the weights 1, 1 and 3 example. What do you give up by keeping this state in the database (speed, contention)?

7. **Retries and the DLQ.** What counts as a failure, how is the delay computed, when does a job go to the DLQ, and what exactly does a replay change?

8. **DAG and cascade.** How do you store dependencies, find children, detect a loop, and unblock a child exactly once when parents finish together? How does a cascade avoid doing the same job twice?

9. **Failure halfway.** For each of these, say what state is left in the database and how your design recovers: a worker dies in the middle of a job, the API dies after saving a job but before replying, a workflow is created halfway, and the cron loop dies between choosing a tick and creating the job.

10. **Running it for real on AWS, and scaling.** Where would the API, workers and MongoDB run (for example ECS or EKS, and Amazon DocumentDB or MongoDB Atlas)? How would you handle secrets (for example AWS Secrets Manager), deploys without losing running jobs, autoscaling workers by queue depth, and monitoring? What gets slow or breaks first when the number of tenants, jobs or workers grows 100 times, and what would you change?

Also add a short section, **"What I left out and what I would build next."** Be specific.
## 10. Failure and threat note
In 5 to 10 lines, list the ways a careless or malicious user, or a broken part of the system, could cause harm. For each one, say whether you defended against it, and how. For the ones you chose not to handle, say why.

Think about at least these cases:

- A tenant who floods the queue with jobs, or sends huge payloads.

- A tenant who tries to read or cancel another tenant's jobs by guessing ids.

- A tenant who builds a very large or very deep workflow, or tries to hide a loop.

- A job that crashes or hangs every worker that runs it (a poison job).

- A client that retries a request after a timeout and creates duplicates.

- A worker that is slow, frozen or disconnected, and then comes back.

- A worker or database machine with the wrong clock.

- A stolen or leaked API key.

- A cron expression that creates a huge number of jobs.

Be honest. A short list of real limits is worth more than a long list of claims you cannot prove.
## 11. Optional extras
Try these only after everything above works. They do not make up for missing core features or failing tests.

- **Audit log:** a record of important actions (job created, claimed, finished, failed, canceled, replayed) with an API to read it per tenant.

- **Metrics:** a /metrics endpoint with queue depth per tenant, claim rate, retry count, lease expiries, and time spent waiting before a job starts.

- **Job cost:** let a job declare a cost from 1 to 10, and make fair scheduling count cost and not just the number of jobs.

- **Per-tenant limits:** a cap on running jobs at the same time, and a rate limit on job creation, with clear 429 answers.

- **Live status:** a streaming endpoint (server-sent events) that shows a job's status changes.

- **Structured logs:** JSON logs with a job id, tenant id, worker id and token on every line, so one job's story can be followed across workers.

- **Graceful drain:** a command that stops a worker only after its current job is done.
## 12. What to submit
Stop exactly at the time you are told and submit what you have, even if it is incomplete. Incomplete but honest is better than unfinished but claimed as done.

| Item | What we expect |
| --- | --- |
| Source repository | Complete code, setup steps, seed steps, demo tenant keys, and a .env.example with no secrets. |
| Docker files | Files that start the whole system (database, API, 3 workers, seed) with one documented command. |
| Architecture document | The document from section 9, with at least one diagram. |
| DSA notes | The write-up from section 6, including the explain() output. |
| Failure and threat note | The note from section 10. |
| Tests | The test suite from section 8, with one documented command and a map from requirement to test. |
| Complete AI history | Every prompt you gave, every answer you got, your follow-ups and your debugging exchanges for this Task, as an export, a shared link or a transcript. Include the whole conversation, not selected parts. Remove secrets and unrelated conversations. |
| Decision notes | Your key technical decisions, the AI-written code you corrected or rejected and why, and how you checked your work. List at least three things the AI got wrong. |
| Demo | A short recording or screenshots showing: a normal job run, a worker killed mid-job and the job finishing elsewhere, a zombie worker rejected by its fencing token, fair sharing between tenants, a retry reaching the dead-letter queue and a replay, and a workflow with a failed parent. |
| Known limitations | An honest list of what is incomplete, buggy or not handled. |
## 13. How we evaluate


| Area | Weight |
| --- | --- |
| Correctness of the challenge features (claiming, leases, fencing, fairness, retries and DLQ, DAG and cascade), checked with our own tests, including a killed worker, 50 concurrent claimers and clock skew | 35% |
| Automated tests you wrote: coverage of the table in section 8, repeatability, and use of a real database | 15% |
| Data structures and algorithms: right choices, big-O reasoning, and explain() proof | 15% |
| Architecture document and failure and threat note | 10% |
| Tenant isolation and API quality: status codes, validation, idempotency, pagination | 10% |
| AI-assisted development and verification: history, corrections, and how you checked the output | 10% |
| Code quality and error handling | 5% |
**Bonus:** up to 5 extra points for optional extras from section 11 that work and are tested. A bonus never makes up for missing core features.

**Docker:** it is required. If the one command does not start a usable system from a clean checkout, we cannot run most of our checks, and the scores for the areas above drop sharply.

**How we read your AI history:** we look at how you directed the tool, what you questioned, and what you fixed. Accepting everything the tool produced without checking will count against you. Being open about what the AI got wrong will count in your favor. A common AI mistake in this kind of Task is a claim that reads a job and then updates it in two steps. We will look for that.
