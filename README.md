# Queue Retry and Replay Planner

**Standalone Windows, macOS, and Linux setup:** Python 3.11+. The server opens the app in your browser and runs on this computer only. Run `py -3 server.py` on Windows or `python3 server.py` on macOS/Linux. If the browser does not open, visit the localhost URL printed in the terminal. This repo includes the shared local UI, API, and opt-in history, so the combined workbench is not required.

Default address: http://127.0.0.1:8783/. Run `python verify.py` for this app and HTTP tests. This is an AI-assisted portfolio project; the linked Devpost award belongs to the original team. [Maintainer portfolio](https://github.com/KALAISELVISENTHILKUMAR).

Create a reviewable replay manifest without reconnecting jobs to live workers or repeating their side effects. Import Lambda SQS `Records`, AWS CLI `Messages`, or `{"jobs":[{"id":"...", "queue":"...", "attempts":1}]}`. Add confirmed history as `{"failures":[{"id":"...", "status":"retryable", "at_epoch_s":1000, "attempts":1}]}`; `terminal` and `completed` also suppress replay. Upload history separately or combine sections. Receive count is not proof a job failed: absent history is held for review.

```sh
python lab.py queue-export.json --options '{"now_epoch_s":1000,"replays_per_minute":1}'
python -m unittest discover -v
```

Options: `now_epoch_s`, `max_attempts`, `base_delay_s`, `max_delay_s`, `replays_per_minute`. The planner uses capped exponential backoff and fixed UTC minute buckets. Confirm that source-side idempotency, retained messages, and application owners are ready before acting on the plan. FIFO jobs are held for manual ordering review. This builds a manifest only: no worker execution, cloud calls, queue changes, or autonomous redrive. The platform records analysis history; this planner does not maintain a live queue.

Inspiration: [Smart Meeting Assistant](https://devpost.com/software/smart-meeting-assistant). Format reference: [Lambda with Amazon SQS](https://docs.aws.amazon.com/lambda/latest/dg/with-sqs.html).
