# Therapy Session Explorer

A Python backend for submitting therapy sessions, tracking processing, and reviewing findings backed by playable client quotes.

## Project status

**Milestone 2 is in progress.** The Session API and Analysis Worker steps are complete for the mock-backed transcript flow. The Media Worker can prepare media, dispatch transcription, and cut verified quote clips in offline tests. The next task is to **connect the media handler to the RabbitMQ consumer and test dispatch with mocks**.

| Step | Scope | Status |
|---|---|---|
| 0 | Choose three excerpts and record their metadata in [excerpts.json](data/excerpts.json). | Complete |
| 1 | Set up RabbitMQ, SeaweedFS, and shared message models. | Implemented. Live infrastructure tests are pending. |
| 2 | Build the Session API and SQLite persistence. | Complete. An automated test covers media submission, transcript retrieval, speaker-role confirmation, analysis dispatch, and result retrieval under the same job ID. |
| 3 | Build the Analysis Worker with a mock LLM and verify citations against client turns. | Complete with mocks. The transcript submission-to-result test runs both consumers and checks the stored result, final job status, verified quote, and playback link. |
| 4 | Build the FFmpeg Media Worker and verify clipping and playback with synthetic media. | In progress. Media preparation, transcription dispatch, and quote clipping are tested with mocks. Queue consumption, playback integration, and live FFmpeg verification remain. |
| 5 | Build the Transcription Worker with mock Deepgram and run all four Python services together in Compose. | Planned |
| 6 | Connect real Deepgram and LLM providers and demonstrate both input paths in Requestly. | Planned |

## Current capabilities

- Submit a single session or a batch of full media files, pre-cut clips, or transcripts with known speaker roles. Each valid item gets a job ID. Invalid items receive individual errors.
- List an owner's sessions and read a job's stage, status, and failure reason.
- Consume worker events from RabbitMQ and record progress, transcript keys, and result keys in SQLite.
- Retrieve an uploaded transcript immediately, or retrieve a media transcript after its ready event has been processed.
- Confirm speaker roles for a media transcript and queue it for analysis with its transcript and audio references.
- Retrieve a stored analysis result after a completion event records its object key.
- Verify proposed citations against client turns during result assembly, with unit tests covering supported and unsupported quotes.
- Run analysis locally with the mock model, discard unsupported citations, and attach timestamped YouTube playback links for transcript submissions.
- Process one analysis job using the S3 storage interface and an injected event publisher. A retry can reuse an already stored result.
- Run `python -m analysis_worker` to consume and validate `analysis.jobs` messages. The worker rejects malformed deliveries before processing and acknowledges a valid delivery after its handler returns.
- Retry a failed analysis attempt with a confirmed replacement delivery, reuse an already stored result, and publish a failure reason if processing attempts are exhausted.
- Submit a transcript to the API and retrieve a finished result produced by the Analysis Worker with the mock LLM in the automated suite.
- Build and run a Media Worker audio extraction command through an injectable FFmpeg interface. Tests simulate the process and its file output.
- Prepare one media job with simulated FFmpeg and storage, then publish a transcription task that references the stored WAV file.
- Cut multiple quote clips from one excerpt WAV and return their object keys. The handler validates the time ranges and quote IDs before accessing storage.

The automated API suite uses real SQLite and mocked RabbitMQ and SeaweedFS connections. The Media Worker consumer, the Transcription Worker, and the complete processing pipeline remain to be built.

## Service boundaries

| Component | Responsibility |
|---|---|
| HTTP client, such as Requestly | Submits sessions and reads progress using the returned `job_id`. |
| Session API | Owns SQLite reads and writes. Stores session records and object keys, publishes initial jobs, and consumes progress events. |
| RabbitMQ | Carries JSON messages with job IDs, object keys, and processing parameters. Queues are durable and job messages are persistent. |
| SeaweedFS (S3) | Stores media and transcript contents. Extracted audio, quote clips, and results will also use object storage. |
| Workers | Will read their input objects directly from S3 using the keys in job messages and report progress through `job.events`. |

## HTTP contract

All current endpoints require `X-Owner-ID`. The caller supplies this identifier for local development. Authentication remains unimplemented.

| Implemented endpoint | Behavior |
|---|---|
| `POST /sessions` | Accepts `multipart/form-data` with a text field named `sessions` containing a JSON array, including for single submissions. Returns `202` with one outcome per item in input order. |
| `GET /sessions` | Lists the owner's sessions, newest first. |
| `GET /sessions/{job_id}` | Returns the title, source type, stage, status, and failure reason when present. |
| `GET /sessions/{job_id}/transcript` | Returns a JSON array of `Turn` objects when the transcript is available. |
| `GET /sessions/{job_id}/result` | Returns the stored analysis JSON object once the job is completed and a result key is available. The Analysis Worker result contract is described below. |
| `POST /sessions/{job_id}/roles` | Accepts a JSON `role_map` for a session waiting for role confirmation. The keys must match the transcript's speaker labels, and each value must be `client` or `therapist`. Returns `202` with the current job status after confirmed dispatch. |

- **Media input.** Provide `title`, `source_type: "media"`, `media_kind`, and `file_field`. The value of `file_field` names the multipart file part. For `full`, also provide `start_seconds` and `duration_seconds`. For `clip`, attach the pre-cut file and omit the cutting times.
- **Transcript input.** Provide `title`, `source_type: "transcript"`, `turns`, and `youtube_url`. Provide `excerpt_start_seconds` when the excerpt starts after the beginning of the original video. If speaker labels are anything other than `client` and `therapist`, provide a `role_map` covering every speaker.
- **Submission failures.** A missing attachment produces an error for that item while the batch continues. If RabbitMQ does not confirm dispatch for a stored job, its response and SQLite record report `failed`.
- **Read errors.** Job-specific routes return `404` for a missing job or a job belonging to another owner. Transcript reads return `409` when the record has no transcript key. Result reads return `409` until the job is completed and has a result key. Both routes return `502` when the stored object cannot be retrieved or fails validation.
- **Role confirmation retries.** An invalid speaker map returns `422`. A different saved map, a session at the wrong stage, or a concurrent dispatch in progress returns `409`. Repeating the same map after confirmed dispatch returns the current status without publishing again. An unconfirmed publish returns `503` and can be retried with the same map while the session is still waiting. A lost broker acknowledgment can lead to redelivery, so the Analysis Worker will need to deduplicate by `job_id`.

## RabbitMQ contracts

Each job keeps its `job_id` throughout processing. The [Pydantic message models](shared/schemas.py) define the message fields and defaults.

| Queue and model | Producer → Consumer | Payload and current behavior |
|---|---|---|
| `media.jobs` · `MediaJobMessage` | Session API → Media Worker | The API publishes `prepare` messages with the uploaded file key and any cutting times. The handler also supports `clip_quotes` with `media_key` pointing to excerpt audio and `quote_clips` containing IDs and time ranges. Queue consumption and a producer for `clip_quotes` are planned. |
| `transcribe.jobs` · `TranscribeJobMessage` | Media Worker → Transcription Worker | `job_id` and `audio_key`. The media preparation handler publishes after saving the audio. The media queue consumer and the Transcription Worker are planned. |
| `analysis.jobs` · `AnalysisJobMessage` | Session API → Analysis Worker | `job_id`, `transcript_key`, `source_type`, and `role_map`, with audio or YouTube metadata as applicable. The API publishes for uploaded transcripts with known roles and for media sessions after role confirmation. The worker validates and consumes these messages. |
| `job.events` · `JobEventMessage` | Workers → Session API | `job_id`, `stage`, `status`, optional `error`, and `data` for object references. The API consumer and the analysis job handler are tested with simulated deliveries and publication. |

## Storage and progress rules

- Write the object to S3 before sending its key in a message. The API stores uploaded media at `raw/{job_id}/media` and uploaded transcripts at `transcripts/{job_id}.json`.
- A transcript is a JSON array of turns with `id`, `speaker`, `text`, `start_time`, and `end_time`. Turn times are relative to the excerpt start, in seconds. YouTube quote timestamps add `excerpt_start_seconds` to the turn start.
- Queued stages and `waiting_role_confirmation` use `waiting`. Processing stages use `running`. `completed` uses `finished`. A failure uses `status: "failed"` with a reason in `error`. For failures tied to a specific processing stage, report that stage so the API can discard stale failures.
- A media transcript-ready event includes `data.transcript_key` and the `data.audio_key` needed later for quote playback. The API also accepts earlier events that only carry `data.transcript_key`. A completion event includes `data.result_key` when a stored analysis result is available for retrieval.
- The event consumer acknowledges valid deliveries after SQLite processing. Duplicate or late events preserve newer progress, and unknown job IDs do not create jobs. The consumer rejects malformed events and reconnects without acknowledging a delivery if a transient database failure interrupts processing.

The [media preparation handler](media_worker/jobs.py) publishes `processing_media` with `running`. It stores an excerpt cut from a full upload at `media/{job_id}/excerpt.mp4` and uses the original key for a pre-cut upload. It extracts mono PCM WAV audio from the excerpt and stores it at `audio/{job_id}.wav`. After storage succeeds, it publishes `TranscribeJobMessage` and then reports `queued_transcription` with both `data.audio_key` and `data.excerpt_media_key`. Media processing failures report `failed`. Storage and publication errors propagate to the caller.

For `clip_quotes`, each `QuoteClipRequest` supplies a unique `quote_id` and excerpt-relative seconds satisfying `0 <= start_time < end_time`. The handler downloads the excerpt WAV once, creates the requested clips, and stores them at `quotes/{job_id}/{encoded_quote_id}.wav`. It returns a mapping from the original quote IDs to their stored keys. The API playback integration is planned.

Example transcript-ready event:

```json
{
  "job_id": "job-123",
  "stage": "waiting_role_confirmation",
  "status": "waiting",
  "data": {
    "transcript_key": "transcripts/job-123.json",
    "audio_key": "audio/job-123.wav"
  }
}
```

## Analysis result contract

The [analysis models](analysis_worker/schemas.py) define a result with `job_id`, `findings`, and `follow_up_questions`. Findings include an ID, topic, summary, and a kind of `happiness`, `sadness`, or `change`. Follow-up questions include an ID and question text. Each returned item has at least one verified quote in `evidence`.

The model proposes a `turn_id` and exact quote text. The [citation verifier](analysis_worker/verifier.py) accepts it only when the ID identifies one turn, the role map assigns the speaker to `client`, and the quote is a nonblank substring of the turn. Verified evidence uses the source turn's start and end times. Transcript submissions with a YouTube source receive playback links during result assembly.

The [analysis pipeline](analysis_worker/analysis.py) validates every proposal against `AnalysisProposal`, including nested fields. A format error gets one retry with field-level feedback. Unsupported citations are removed separately, and items without evidence are omitted.

The [analysis job handler](analysis_worker/jobs.py) publishes `analyzing` with `running` before a new analysis and saves the result to `results/{job_id}.json` before publishing `completed` with `finished` and `data.result_key`. If a publish fails after the write, a later attempt can read the stored result and publish completion again. An invalid stored transcript or a second model-format error produces an event with `stage: "analyzing"`, `status: "failed"`, and a failure reason for the API. Other storage and publication failures propagate to the caller for retry.

The [consumer entry point](analysis_worker/__main__.py) allows three processing attempts per job, using the `x-retries` message header. It acknowledges the original delivery after RabbitMQ confirms the replacement message or the terminal event. A processing error on the last attempt produces a failure event. If an event cannot be confirmed after the retry limit, the consumer closes with the original delivery unacknowledged. In particular, a failed completion publication leaves the saved result intact for redelivery.

The [provider adapter](analysis_worker/llm.py) defaults to `USE_MOCK_LLM=true`. To enable OpenAI Chat Completions with strict Structured Outputs locally, set `USE_MOCK_LLM=false` and `LLM_API_KEY` in the Git-ignored `.env`. The tracked [environment example](.env.example) contains blank key values. Deployments can inject the same settings through the process environment. The model for the Analysis Worker is selected by `ANALYSIS_LLM_MODEL` in [project_models.py](project_models.py). Real mode sends turn IDs, labels, text, and the role map to OpenAI. The adapter's request and response handling have been tested with mocked HTTP.

## Verification and maintenance

Latest verification: 89 automated tests passed, including media preparation and quote clipping with mocked FFmpeg and storage. Real FFmpeg clipping accuracy and live service checks are pending.

Run the local automated suite from the project root:

```bash
python -m pytest -q tests/test_media_ffmpeg.py tests/test_media_jobs.py tests/test_analysis.py tests/test_analysis_consumer.py tests/test_analysis_jobs.py tests/test_analysis_verifier.py tests/test_session_submission.py tests/test_session_events_consumer.py tests/test_schemas.py
```

[API routes](session_api/main.py) · [SQLite persistence](session_api/db.py) · [Event consumer](session_api/events_consumer.py) · [FFmpeg interface](media_worker/ffmpeg.py) · [Submission tests](tests/test_session_submission.py)

Update the roadmap, current capabilities, verification status, and next task in the same change that advances the project. When a queue, field, file format, or status transition changes, update the affected contracts and tests alongside the implementation.
