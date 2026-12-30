# Notes

# Notes

**Team:** Aryn Amangeldi (Solo)

**How to run my image:**

Clone my repository and run `./test.sh` to build the Docker image and execute the automated tests.

To run the published image, set the IMAGE environment variable to `ghcr.io/amangeldiaryn-source/cdc-lab2:<commit-sha>` and run `docker compose up`.

**One design decision and why:**

I used a separate outgoing queue and background worker for each peer. This allows the server to respond immediately to client requests, even when another node is unavailable. A threading lock protects shared data against race conditions.

**One bug I had, how I found it, and a link to the commit that fixed it:**

During initial testing, the POST /say endpoint returned HTTP 404 because message handling had not been implemented. I discovered this by running the Part 1 tests and resolved it by implementing the message handlers and background delivery.

Fix: https://github.com/amangeldiaryn-source/cdc-lab2/commit/2433760

**Results:**

All 12 tests for Parts 1–5 passed locally, including chaos testing. Part 6 was omitted because it is optional for individual submissions.
