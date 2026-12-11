# Therapy Session Explorer

A Python backend for submitting therapy sessions, tracking processing, and reviewing findings backed by playable client quotes.

## Project status

**Milestone 3 is verified in mock provider mode, with live Deepgram transcription also verified.** The mock media flow was demonstrated in Requestly, including playback from a signed link. Local checks verified owner isolation. A fresh synthetic media submission in Requestly also reached role confirmation with timestamped turns from live Deepgram. Docker Compose recovery and Session API log and trace privacy are covered by automated tests.

**Milestone 4 is in progress.** The Analysis Worker verifies and groups moments by topic, and the Session API can find them across an authenticated user's completed sessions. The next task is demonstrating the two-session search and playback in Requestly.

**Milestone 5 is implemented and verified locally in mock provider mode.** New results include up to three evidence-backed questions with a rationale. The Session API reuses jobs or saved transcripts on repeat submission. Session owners can save verified quotes as bookmarks with private notes. The next task is demonstrating this flow in Requestly.

**Milestone 6 is in progress.** New Relic shows a completed rehearsal job spanning the API and all three workers, including a 5,391 ms analysis queue wait. The live rehearsal verified both cache hits in local spans. Viewing the repeat-submission cache span in New Relic is the remaining telemetry check for the video. The local `cProfile` comparison verified improved playback URL assembly with identical output.

| Step | Scope | Status |
|---|---|---|
| 0 | Choose three excerpts and record their metadata in [excerpts.json](data/excerpts.json). | Complete |
| 1 | Set up RabbitMQ, SeaweedFS, and shared message models. | Complete. Both infrastructure services were exercised by the live Compose workflow. |
| 2 | Build the Session API and SQLite persistence. | Complete. An automated test covers media submission, transcript retrieval, speaker-role confirmation, analysis dispatch, and result retrieval under the same job ID. |
| 3 | Build the Analysis Worker with a mock LLM and verify citations against client turns. | Complete with mocks. The transcript submission-to-result test runs both consumers and checks the stored result, final job status, verified quote, and playback link. |
| 4 | Build the FFmpeg Media Worker and verify clipping and playback with synthetic media. | Complete. Preparation, quote dispatch, and API playback are tested with mocks. Real FFmpeg checks verified the full-video excerpt and extracted audio, plus an exact WAV quote cut. |
| 5 | Build the Transcription Worker with mock Deepgram and run all four Python services together in Compose. | Complete. All six containers started, both input paths reached a result, and a queued analysis job completed after the Analysis Worker was stopped and started. |
| 6 | Connect Deepgram and a free OpenRouter model and demonstrate both input paths in Requestly. | Live Deepgram transcription verified in Requestly with synthetic media. A live Muse Ember job completed with verified citations for a synthetic transcript submitted through the API. The media-to-playback flow was demonstrated with mock providers. The transcript-only demonstration in Requestly is pending. |
| 7 | Verify fresh Compose startup and recovery from worker and stack shutdown. | Verified with synthetic media and mock providers. The test uses the real broker, object store, database, and FFmpeg. |
| 8 | Authenticate two test users and enforce session ownership. | Implemented. Local tests cover invalid credentials, attempts to override the owner, cross-user access, and private data in submission errors. |
| 9 | Issue time-limited quote links and verify privacy in logs and traces. | Signed playback and Session API privacy verified locally. The trace check inspects exported OpenTelemetry spans for successful and failed requests. |
| 10 | Define the exchange and proposal contracts for topic and feeling analysis. | Implemented and verified with the mock model and stubbed OpenRouter HTTP. |
| 11 | Validate each proposed item and report rejection reasons. | Implemented. Local tests verify that an item with any invalid reference is rejected, valid siblings are saved, and rejected items do not dispatch playback clips. |
| 12 | Group verified moments within a session by topic and order them chronologically. | Implemented. Local tests cover matching labels, ordering by the earliest supporting turn, and media and YouTube playback. |
| 13 | Find topic examples across an owner's sessions. | Implemented. Local tests cover two matches, titles, playback references, legacy results, and owner isolation. |
| 14 | Demonstrate topic search and playback across two sessions in Requestly. | Manual verification pending. |
| 15 | Generate up to three next-session questions with rationales and verified evidence. | Implemented. Local tests cover the session-wide limit, deduplication, invalid citations, insufficient evidence, and playback. |
| 16 | Identify repeat submissions by owner and excerpt. | Implemented. Tests cover media content and cut parameters, transcript provenance, a ready transcript, and owner isolation. |
| 17 | Reuse saved transcripts and analyses on repeat submission. | Implemented. Tests cover identical and concurrent requests, prompt and role changes, and reuse after restart. |
| 18 | Save verified quotes as private bookmarks with optional notes. | Implemented. Tests cover owner-only access, note updates, deletion, restart recovery, and playback. |
| 19 | Demonstrate the Milestone 5 workflow in Requestly. | Pending. |
| 20 | Export local OpenTelemetry spans for worker processing. | Implemented. Local tests cover media preparation, transcription, analysis, quote clipping, and safe error status. |
| 21 | Propagate trace context and link role confirmation to the original job. | Implemented. Local tests verify parent spans across all four services, role confirmation after an API restart, and retry compatibility. Compose verification of propagation is pending. |
| 22 | Record analysis queue timing and verify the trace against job status. | Implemented and verified locally with a simulated broker and clock. The opt-in Compose test checks the measured wait and trace against the completed job. Live verification is pending. |
| 23 | Compare a local Python processing change with cProfile. | Verified locally. Reusing playback URLs halved URL-building calls on the synthetic transcript, reduced the measured runtime, and preserved byte-identical output. |
| 24 | Export traces to New Relic and record transcript and analysis cache hits. | Verified a full job trace in New Relic EU, with all four services and a 5,391 ms queue wait. Both cache hits were verified in local spans. New Relic visibility of the repeat-submission cache span is pending. |
| 25 | Rehearse the recording workflow on a fresh media excerpt. | Passed against the live local stack using synthetic audio, Deepgram, and Muse Ember. Verified both cache hits locally, WAV playback, owner isolation, and persistence across Compose restart. Confirmed all job stages in New Relic in a later rehearsal. The two-session topic search remains to be checked. |

## Current capabilities

- Submit a single session or a batch of full media files, pre-cut clips, or transcripts with known speaker roles. Each accepted item gets a new or existing job ID. Invalid items receive individual errors.
- Identify an earlier submission of the same excerpt by the same owner and report whether it has a saved transcript.
- Reuse the existing job for matching analysis settings, or enqueue analysis of the saved transcript when the prompt or speaker roles change.
- List an owner's sessions and read a job's stage, status, and failure reason.
- Identify the owner of every session request from a bearer token. Two separately configured test users can submit and retrieve their own sessions.
- Consume worker events from RabbitMQ and record progress, transcript keys, and result keys in SQLite.
- Retrieve an uploaded transcript immediately, or retrieve a media transcript after its ready event has been processed.
- Confirm speaker roles for a media transcript and queue it for analysis with its transcript and audio references.
- Retrieve a stored analysis result after a completion event records its object key.
- Review a session's verified moments grouped by topic, with each moment's feeling, evidence, and playback reference.
- Search completed sessions by topic and return matching moments with their session titles and playback references.
- Suggest up to three questions for the next meeting, with short rationales and playable client evidence when available. Report when there is too little evidence to suggest a specific question.
- Save verified quotes as bookmarks with optional private notes and open their playback references later.
- Verify every proposed item's references against unique client turns from the session transcript. Return rejection reasons for invalid items alongside verified findings and questions.
- Send overlapping transcript exchanges to the analysis model. Store separate findings for distinct feelings about the same topic, with evidence taken from the original transcript.
- Run analysis locally with the mock model and attach timestamped YouTube playback links for transcript submissions.
- Reuse the YouTube URL for a cited start time within one analysis run. A reproducible local profiling script measures the analysis path using a synthetic transcript and mock model.
- Process one analysis job using the S3 storage interface and an injected event publisher. A retry can reuse an already stored result.
- Run `python -m analysis_worker` to consume and validate `analysis.jobs` messages. The worker rejects malformed deliveries before processing and acknowledges a valid delivery after its handler returns.
- Retry a failed analysis attempt with a confirmed replacement delivery, reuse an already stored result, and publish a failure reason if processing attempts are exhausted.
- Submit a transcript to the API and retrieve a finished result produced by the Analysis Worker with the mock LLM in the automated suite.
- Build and run a Media Worker audio extraction command through an injectable FFmpeg interface. Tests simulate the process and its file output.
- Prepare one media job with simulated FFmpeg and storage, then publish a transcription task that references the stored WAV file.
- Cut multiple quote clips from one excerpt WAV and return their object keys. The handler validates the time ranges and quote IDs before accessing storage.
- Run `python -m media_worker` to consume media preparation and quote-clipping jobs with confirmed publication and bounded retries.
- Retrieve a quote WAV through the owner-scoped API or request a signed link that plays the saved clip for five minutes.
- Export local Session API request spans with the HTTP method, route template, status code, and timing. Trace export is opt-in.
- Produce a deterministic two-speaker transcript through the mock transcriber and load it with the same schema used by the Analysis Worker.
- Send prepared WAV files to Deepgram in real provider mode and map its timestamped, speaker-labeled utterances to the shared transcript schema. The Deepgram and OpenRouter adapters are tested together with synthetic input and simulated HTTP responses.
- Process a transcription job, store its turns, and make them available for role confirmation through an injected event publisher.
- Run `python -m transcription_worker` to consume `transcribe.jobs` with confirmed event publication and bounded retries.
- Start all six containers from one script. The API uses a named SQLite volume and exposes port 8000 on the local machine.
- Export local job processing spans from the Media, Transcription, and Analysis workers, including job ID, stage, timing, and failure status.
- Continue a job's trace across RabbitMQ deliveries and progress events. Role confirmation resumes the submission trace using context saved in SQLite.
- Record the time from publication to receipt of each analysis attempt as `job.queue_wait_ms` on its processing span.
- Export trace batches over OTLP/HTTP from the Session API and workers and record transcript and analysis cache hits for successful submission items. Verification of the remote export is pending.
- Continue accepting sessions and processing transcription while the Analysis Worker is stopped. The Compose recovery test checks the pending analysis message, completion under the original job ID, and retrieval of the transcript, result, and clip after `docker compose down` and startup.

The automated API suite and standalone media-to-playback system test use real SQLite and mocked RabbitMQ and SeaweedFS connections. The system test invokes all four services and uses mock transcription, a mock LLM, and a simulated FFmpeg process.

## Service boundaries

| Component | Responsibility |
|---|---|
| HTTP client, such as Requestly | Submits sessions and reads progress using the returned `job_id`. |
| Session API | Owns SQLite reads and writes. Stores session records and object keys, publishes initial jobs, and consumes progress events. |
| RabbitMQ | Carries JSON messages with job IDs, object keys, and processing parameters. Queues are durable and job messages are persistent. |
| SeaweedFS (S3) | Stores media, extracted audio, transcripts, quote clips, and analysis results. |
| Workers | Read their input objects directly from S3 using the keys in job messages and report progress through `job.events`. |

### Service images

Each image uses the repository root as its build context so it can copy the shared modules and the common runtime requirements. The build context excludes the local `.env` and virtual environment.

| Service | Dockerfile | Container command |
|---|---|---|
| Session API | [session_api/Dockerfile](session_api/Dockerfile) | `python -m uvicorn session_api.main:app --host 0.0.0.0 --port 8000 --no-access-log` |
| Media Worker | [media_worker/Dockerfile](media_worker/Dockerfile) | `python -m media_worker`. The image also installs FFmpeg. |
| Transcription Worker | [transcription_worker/Dockerfile](transcription_worker/Dockerfile) | `python -m transcription_worker` |
| Analysis Worker | [analysis_worker/Dockerfile](analysis_worker/Dockerfile) | `python -m analysis_worker` |

### Run the containerized stack

Start Docker Desktop and run from the project root:

```bash
docker compose up --build -d
```

To wait for readiness before the command returns, run the [launcher](scripts/run_system.sh):

```bash
./scripts/run_system.sh
```

The launcher runs `docker compose up --build --wait`. Docker fetches missing base and infrastructure images and builds the four Python service images. The services use `rabbitmq:5672` and `http://seaweedfs:8333` inside the Compose network. The Session API uses `/data/sessions.sqlite` on the named `session_api_data` volume. Once startup completes, the API and its documentation are available at `http://127.0.0.1:8000` and `http://127.0.0.1:8000/docs`.

The default startup uses the mock providers. Compose reads local credentials and provider settings from the environment or the Git-ignored `.env`. FFmpeg runs inside the Media Worker container.

### Service communication flow

Read the diagram from top to bottom. Each arrow is a RabbitMQ message, and its label identifies the queue. The same `job_id` follows the session throughout the flow.

```mermaid
sequenceDiagram
    participant API as Session API
    participant Media as Media Worker
    participant Transcription as Transcription Worker
    participant Analysis as Analysis Worker

    alt Media upload
        Note over API: Save uploaded media and create a job ID
        API->>Media: media.jobs · prepare · media key and cut range
        Note over Media: Prepare the excerpt and save its WAV
        Media->>Transcription: transcribe.jobs · audio key
        Note over Transcription: Transcribe the audio and save speaker turns
        Transcription-->>API: job.events · waiting_role_confirmation · transcript key and audio key
        Note over API: Owner reviews the transcript and confirms speaker roles
    else Transcript upload with known roles
        Note over API: Validate and save the uploaded transcript
    end

    API->>Analysis: analysis.jobs · transcript key, role map, and playback metadata
    Note over Analysis: Generate findings and verify citations against client turns

    alt Media result with verified quotes
        Analysis-->>API: job.events · clipping_quotes
        Analysis->>Media: media.jobs · clip_quotes · audio key, quote ranges, and result key
        Note over Media: Cut and save the quote WAV files
        Media-->>API: job.events · completed · result key and quote clip keys
    else Transcript result or no quote clips required
        Analysis-->>API: job.events · completed · result key
    end

    Note over API: Expose the result and its playback links by job ID
```

## HTTP contract

The API derives the caller's owner ID from `Authorization: Bearer <token>` on all owner-scoped `/sessions` routes. A missing or invalid bearer token returns `401` with `WWW-Authenticate: Bearer`. A valid caller gets `404` for another owner's job. The session list returns only jobs that belong to the authenticated caller. The signed playback route authenticates the link in its query string. API documentation remains available without credentials.

| Implemented endpoint | Behavior |
|---|---|
| `POST /sessions` | Accepts `multipart/form-data` with a text field named `sessions` containing a JSON array, including for single submissions. Returns `202` with one outcome per item in input order. A repeated excerpt can include `excerpt_match`. |
| `GET /sessions` | Lists the owner's sessions, newest first. |
| `GET /sessions/topics/search?topic=work` | Returns the authenticated owner's completed sessions that match the topic. Each match contains `job_id`, `title`, `topic`, and `moments`. |
| `GET /sessions/{job_id}` | Returns the title, source type, stage, status, and failure reason when present. |
| `GET /sessions/{job_id}/transcript` | Returns a JSON array of `Turn` objects when the transcript is available. |
| `GET /sessions/{job_id}/result` | Returns the stored analysis JSON once the job is completed. Newly generated results include chronological moments grouped under `topics`. |
| `GET /sessions/{job_id}/bookmarks` | Lists the authenticated owner's bookmarks for a completed session in creation order. Each entry contains `job_id`, `turn_id`, optional `note`, and the verified `quote`. |
| `PUT /sessions/{job_id}/bookmarks/{turn_id}` | Saves or updates a bookmark for a turn cited in a verified finding or question. Accepts a JSON object with optional `note` of up to 1,000 characters and returns the saved bookmark. |
| `DELETE /sessions/{job_id}/bookmarks/{turn_id}` | Removes the bookmark in an owned, completed session. Returns `204`, including when the bookmark was already absent. |
| `GET /sessions/{job_id}/quotes/{quote_id}` | Returns the authenticated owner's stored quote clip as `audio/wav`. |
| `POST /sessions/{job_id}/quotes/{quote_id}/link` | Checks ownership and clip readiness, then returns `url` and `expires_at` (UTC). The response is private and non-cacheable. |
| `GET /sessions/{job_id}/quotes/{quote_id}/play?ticket=…` | Verifies the signed link and returns the stored `audio/wav`. A missing, expired, or altered ticket returns `403`. |
| `POST /sessions/{job_id}/roles` | Accepts a JSON `role_map` for a session waiting for role confirmation. The keys must match the transcript's speaker labels, and each value must be `client` or `therapist`. Returns `202` with the current job status after confirmed dispatch. |

### Two test users in Requestly

Configure `SESSION_USER_1_ID`, `SESSION_USER_1_TOKEN`, `SESSION_USER_2_ID`, and `SESSION_USER_2_TOKEN` in the Git-ignored `.env`. See the blank token fields in [the environment example](.env.example). Set a different random token for each user and keep their owner IDs stable. To retain access to an existing session, use its recorded owner ID when configuring the corresponding user. A user slot with an empty token is disabled. Run `docker compose up -d session-api` after changing token settings so Compose applies the new environment.

Create two Requestly environments or saved requests with the same API base URL and a different bearer token in each. Submit a session with one token and save the returned `job_id`. The same token can read `GET /sessions/{job_id}` and its artifacts, while the other token receives `404`. An extra `X-Owner-ID` header has no effect. Store the tokens in local Requestly settings and use placeholders in shared requests.

The API keeps token digests in memory and stores only owner IDs in SQLite. The container disables Uvicorn access logging. Session error logs record the operation and exception type, with a job ID where available. Local tests check that submission errors containing a token, transcript text, or private URL do not write those values to application logs.

### Run the mock demo in Requestly

Run the local stack with both provider mocks enabled:

```bash
USE_MOCK_DEEPGRAM=true USE_MOCK_LLM=true docker compose up --build -d
```

Import the [mock demo collection](data/requestly-mock-demo.postman_collection.json) as a Postman collection in Requestly. Set `owner_token` and `other_token` locally from your configured test users. Attach a pre-cut audio or video file at least two seconds long to the first request. Copy `job_id` from the submission response, then follow the saved requests in order. Use the status request again after role confirmation and wait for `completed`. Fill `quote_id` from the selected evidence's playback path and `playback_url` from the link response. The three requests for the other user should each return `404`.

Mock transcription returns fixed speaker turns. To demonstrate the words as well as the clip timing, use a test recording with “How was work?” in the first 0.8 seconds and “Work was hard.” between 0.9 and 1.8 seconds. The automated Compose test uses a synthetic tone and verifies the clipped WAV duration and matching transcript evidence through the API.

### Open a quote clip in Requestly

Set `CLIP_LINK_SIGNING_KEY` to a separate random value of at least 32 bytes in the Git-ignored `.env`, then run `docker compose up -d session-api` to apply it. Keep this value stable across restarts so existing links retain their remaining lifetime. The link endpoints return `503` when the key is absent.

In an analysis result, find an `audio_clip` entry under a finding or follow-up question's `evidence`. Use the owner's bearer token to send a `POST` to its `playback.url` with `/link` appended. Open the returned `url` to play the existing WAV cut for that client turn. Anyone with the URL can play that clip until `expires_at`, so keep it private. For transcript-only sessions, open the timestamped YouTube URL from the result.

### Session request details

For bookmarks, use the `turn_id` from the selected item's evidence. Each session stores a single bookmark per turn. Saving with an empty JSON object clears any previous note. SQLite stores the turn ID and note with the session ID. The API reads the quote and its playback reference from the verified result. For stored media, use the bookmark's `quote.playback.url` to request a fresh signed link. Saving an uncited turn returns `404`, and a session without a completed result returns `409`. Bookmark reads and writes are marked private and non-cacheable.

For media, the Session API fingerprints the uploaded bytes, the full or pre-cut mode, and the cut parameters. For transcript submissions it fingerprints the submitted turns, YouTube URL, and excerpt start time. Titles, upload names, multipart field names, and speaker-role assignments are independent of excerpt identity. SQLite stores the fingerprint next to the job and looks up matches by owner and fingerprint.

An item can include an optional `analysis_prompt` to focus the analysis. The analysis fingerprint uses that prompt, the configured analysis model, the mock or real provider mode, and the analysis contract version from `project_models.py`. The worker uses the prompt as extra guidance in the existing model contract. Speaker roles are matched separately using the stored role map. For media submitted without roles, an identical repeat returns the first matching job for those analysis settings, including its existing role confirmation state. When a new analysis reuses media and no override is supplied, it uses the source session's confirmed roles when available. Provide a `role_map` on a media repeat to use different roles once its transcript and prepared audio are saved.

When the API finds a previous matching job it includes `excerpt_match` with that job's `job_id` and `transcript_ready`. If the analysis settings also match, the top-level `job_id` identifies that existing job, with its current title and status. This path publishes no new messages. The database checks again when inserting a job so concurrent identical submissions publish only once.

When tracing is enabled, each successful item gets a `submission.cache` span under its `POST /sessions` request span. `submission.item_index` matches the item's response index. `transcription.cache_hit` indicates that the item reused a saved transcript. `analysis.cache_hit` indicates that it reused a completed analysis with a saved result reference. `job.reused` also covers an existing job that is still in progress. A new analysis of a saved transcript reports a transcription hit and an analysis miss. The span contains only the item index and these three booleans.

Changed settings get a new job ID. For a saved media transcript, the job also shares the prepared audio so the new result can produce its own quote clips. Media without confirmed roles waits for role confirmation on the new job. If the matching media is still being transcribed, a request with changed settings reports that the caller can retry once the transcript is ready. Jobs from before fingerprinting remain readable. Jobs that have only an excerpt fingerprint can supply saved artifacts for a new analysis.

- **Media input.** Provide `title`, `source_type: "media"`, `media_kind`, and `file_field`. The value of `file_field` names the multipart file part. For `full`, also provide `start_seconds` and `duration_seconds`. For `clip`, attach the pre-cut file and omit the cutting times.
- **Transcript input.** Provide `title`, `source_type: "transcript"`, `turns`, and `youtube_url`. Provide `excerpt_start_seconds` when the excerpt starts after the beginning of the original video. If speaker labels are anything other than `client` and `therapist`, provide a `role_map` covering every speaker.
- **Submission failures.** A missing attachment produces an error for that item while the batch continues. If RabbitMQ does not confirm dispatch for a stored job, its response and SQLite record report `failed`.
- **Read errors.** Job-specific routes return `404` for a missing job or a job belonging to another owner. Transcript reads return `409` when the record has no transcript key. Result and quote reads return `409` until the job is completed and has a result key. An unknown quote ID returns `404`. Artifact routes return `502` when the stored object cannot be retrieved or fails validation.
- **Role confirmation retries.** An invalid speaker map returns `422`. A different saved map, a session at the wrong stage, or a concurrent dispatch in progress returns `409`. Repeating the same map after confirmed dispatch returns the current status without publishing again. An unconfirmed publish returns `503` and can be retried with the same map while the session is still waiting. A lost broker acknowledgment can lead to redelivery, so the Analysis Worker will need to deduplicate by `job_id`.

## RabbitMQ contracts

Each job keeps its `job_id` throughout processing. The [Pydantic message models](shared/schemas.py) define the message fields and defaults.

The publisher adds the optional W3C `traceparent` AMQP header to each job or event when an active trace is available. It carries the trace ID, parent span ID, and trace flags alongside the existing JSON body. Consumers fall back to a root span when the header is missing or invalid. Retry publications retain `x-retries` and carry forward valid trace context. Incoming HTTP trace headers and baggage are excluded from propagation.

Each `analysis.jobs` publication adds `x-enqueued-at-ms` as an AMQP integer containing the Unix timestamp in milliseconds. A republished retry gets a fresh timestamp. RabbitMQ redelivery of the same message retains its original timestamp. The Analysis Worker accepts existing messages with missing or invalid timing headers and omits the measurement for those deliveries.

| Queue and model | Producer → Consumer | Payload and current behavior |
|---|---|---|
| `media.jobs` · `MediaJobMessage` | Session API or Analysis Worker → Media Worker | The API publishes `prepare` with an uploaded file key and any cutting times. The Analysis Worker publishes `clip_quotes` with the prepared audio key in `media_key`, quote IDs and ranges in `quote_clips`, and the saved analysis `result_key`. |
| `transcribe.jobs` · `TranscribeJobMessage` | Media Worker → Transcription Worker | `job_id` and `audio_key`. The media preparation handler publishes after saving the WAV. The transcription consumer validates the message and uses the configured transcriber. |
| `analysis.jobs` · `AnalysisJobMessage` | Session API → Analysis Worker | `job_id`, `transcript_key`, `source_type`, and `role_map`, with audio or YouTube metadata as applicable. The optional `analysis_prompt` carries additional guidance. The API publishes for eligible transcript uploads, role confirmations, and reanalysis with known roles. The worker validates and consumes these messages. |
| `job.events` · `JobEventMessage` | Workers → Session API | `job_id`, `stage`, `status`, optional `error`, and `data` for object references. The API consumer and the analysis job handler are tested with simulated deliveries and publication. |

## Storage and progress rules

- Write the object to S3 before sending its key in a message. The API stores uploaded media at `raw/{job_id}/media` and uploaded transcripts at `transcripts/{job_id}.json`.
- A transcript is a JSON array of turns with `id`, `speaker`, `text`, `start_time`, and `end_time`. Turn times are relative to the excerpt start, in seconds. YouTube quote timestamps add `excerpt_start_seconds` to the turn start.
- Queued stages and `waiting_role_confirmation` use `waiting`. Processing stages use `running`. `completed` uses `finished`. A failure uses `status: "failed"` with a reason in `error`. For failures tied to a specific processing stage, report that stage so the API can discard stale failures.
- A media transcript-ready event includes `data.transcript_key` and the `data.audio_key` needed later for quote playback. The API also accepts earlier events that only carry `data.transcript_key`. A completion event includes `data.result_key` when a stored analysis result is available for retrieval.
- SQLite stores the submission span's `traceparent` in a nullable column on `jobs`. After checking ownership, role confirmation uses that context as the parent of the dispatch span and links the role-confirmation request span. Existing jobs without stored context continue under the role-confirmation request's trace when API tracing is enabled. The stored trace context is internal.
- The event consumer acknowledges valid deliveries after SQLite processing. Duplicate or late events preserve newer progress, and unknown job IDs do not create jobs. The consumer rejects malformed events and reconnects without acknowledging a delivery if a transient database failure interrupts processing.

The [media preparation handler](media_worker/jobs.py) publishes `processing_media` with `running`. It stores an excerpt cut from a full upload at `media/{job_id}/excerpt.mp4` and uses the original key for a pre-cut upload. It extracts mono PCM WAV audio from the excerpt and stores it at `audio/{job_id}.wav`. After storage succeeds, it publishes `TranscribeJobMessage` and then reports `queued_transcription` with both `data.audio_key` and `data.excerpt_media_key`. Media processing failures report `failed`. Storage and publication errors propagate to the caller.

The [media consumer](media_worker/__main__.py) confirms downstream publications and allows three attempts per preparation job. A processing failure after the last attempt is reported as `failed`. If the last publication cannot be confirmed, the original delivery remains unacknowledged. A lost confirmation or a failure publishing progress after transcription dispatch can result in repeated transcription messages with the same `job_id`.

For `clip_quotes`, each `QuoteClipRequest` supplies a unique `quote_id` and excerpt-relative seconds satisfying `0 <= start_time < end_time`. The handler downloads the excerpt WAV once and stores the requested clips at `quotes/{job_id}/{encoded_quote_id}.wav`. After all clips are saved, the consumer publishes `completed` with `data.result_key` and `data.quote_clips`, a mapping from quote IDs to object keys. The API stores that mapping with the owning job and uses it to authorize clip retrieval.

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

The [analysis worker](analysis_worker/analysis.py) orders turns by excerpt start time and sends them in exchanges of up to eight turns with two turns of overlap. Each provider request contains `turns` with `turn_id`, `role`, and `text`. The role comes from the confirmed role map or is `unknown` for an unmapped speaker.

Each model finding proposes a `topic`, a `feeling`, and `client_turn_ids`. A follow-up question proposes `question`, a short `rationale`, and `client_turn_ids`. The model can use precise labels such as `frustration`, `mixed` for coexisting feelings, and `unclear` when the client's feeling cannot be inferred. Separate moments on the same topic remain separate findings. The worker deduplicates repeated findings with the same evidence across overlapping exchanges.

The [shared result models](shared/analysis_results.py) define the stored result with `job_id`, `findings`, `follow_up_questions`, `rejected_items`, `topics`, and an optional `follow_up_note`. A new finding includes an ID, topic, feeling, summary, kind, and verified quotes in `evidence`. The existing `kind` field uses `happiness` and `sadness` for those feelings and `change` for other labels. Previously stored results may omit `topics`, `rejected_items`, `feeling`, the evidence speaker, or the question rationale.

New results include at most three follow-up questions for the entire session. Each question has an ID, question text, rationale, and verified evidence. The worker selects the first three eligible questions in exchange and proposal order and treats questions with equivalent case and whitespace as duplicates. A question for a media session requires at least one playable client turn. When no question qualifies, `follow_up_questions` is empty and `follow_up_note` explains that the excerpt provides too little evidence. The proposals support the therapist's preparation and leave clinical decisions to the therapist.

Each `topics` entry has a display `name` and a `moments` array containing the corresponding verified findings. The worker collapses whitespace and uses case-insensitive matching for grouping, with the first matching finding providing the display name. Moments are sorted by their earliest supporting quote's start time, with ties in finding order. The worker builds these groups after assigning playback references, so the moments carry the same evidence and playback references as the flat findings. A job with no verified findings has an empty `topics` array.

Topic search uses the same case and whitespace normalization with exact normalized-name matching. Results are ordered by session submission, newest first. The API selects completed result references by the authenticated owner before it reads object storage. Older results can be grouped from saved findings. When an older finding lacks a feeling, the search response uses its recorded happiness or sadness, or `unclear` for other kinds. A search without matches returns `200` with `[]`. A missing or blank topic returns `422`. An unreadable or invalid result returns `502`.

The [citation verifier](analysis_worker/verifier.py) matches evidence IDs to unique nonblank client turns in the session's stored transcript. Each cited turn must also be part of the exchange given to the model. Verified evidence copies the original turn's `speaker`, text, and timing. Transcript submissions with a YouTube source receive timestamped playback links during result assembly.

An empty reference list or any invalid reference rejects the entire finding or question. Other valid items from the same response remain in the result. Each rejection reports `item_type` (`finding` or `follow_up_question`), zero-based `exchange_index` and `item_index`, and one `reason` code. The possible reasons are `no_client_evidence`, `missing_turn`, `ambiguous_turn`, `outside_exchange`, `therapist_turn`, `non_client_turn`, and `blank_turn`. Rejections contain only these diagnostics and are returned with the owner-scoped result. A format error gets one retry per exchange with field-level feedback. Evidence rejections leave the job eligible to complete with the valid items.

The [analysis job handler](analysis_worker/jobs.py) publishes `analyzing` with `running` before a new analysis and saves the result to `results/{job_id}.json`. Transcript jobs and media jobs without clips publish `completed` directly. For media jobs with verified, playable quotes, analysis adds `audio_clip` playback URLs, reports `clipping_quotes`, and dispatches clipping. A later attempt can reuse the saved result and resend the same clip request without calling the LLM again. The Media Worker reports completion for that path. An invalid stored transcript, a second model-format error, or missing prepared audio for required clips produces an analysis failure event. Storage and publication failures propagate to the caller for retry.

The [consumer entry point](analysis_worker/__main__.py) allows three processing attempts per job, using the `x-retries` message header. It acknowledges the original delivery after RabbitMQ confirms the replacement message or the terminal event. A processing error on the last attempt produces a failure event. If an event cannot be confirmed after the retry limit, the consumer closes with the original delivery unacknowledged. In particular, a failed completion publication leaves the saved result intact for redelivery.

The [provider adapter](analysis_worker/llm.py) defaults to `USE_MOCK_LLM=true`. To use OpenRouter locally, set `USE_MOCK_LLM=false` and provide an OpenRouter key in `LLM_API_KEY` in the Git-ignored `.env`. The Analysis Worker uses `meta/muse-ember-1.1:free`, configured in [project_models.py](project_models.py). The adapter restricts requests to `:free` models and specifies zero maximum prices for prompt tokens, completion tokens, and per-request fees. It sends the proposal schema as an instruction and requests JSON object output. The worker validates the proposal against the local schema and retries a format error once. The request contract has been tested with mocked HTTP. Live availability and rate limits depend on OpenRouter. [Muse Ember model](https://openrouter.ai/meta/muse-ember-1.1:free) · [Provider routing](https://openrouter.ai/docs/guides/routing/provider-selection)

## Verification and maintenance

The [transcription interface](transcription_worker/transcriber.py) accepts a local audio path and returns `list[Turn]` using the shared transcript schema. Speaker labels identify distinct voices, and the Session API role confirmation associates those labels with `client` and `therapist`.

The Transcription Worker defaults to `USE_MOCK_DEEPGRAM=true`. Set `USE_MOCK_DEEPGRAM=false` and `DEEPGRAM_API_KEY` in the Git-ignored `.env` to enable Deepgram. The real adapter posts WAV bytes to Deepgram's prerecorded audio endpoint with `TRANSCRIPTION_DEEPGRAM_MODEL` from [project_models.py](project_models.py), diarization, and utterance segmentation. It maps `results.utterances` in response order to `t1`, `t2`, and subsequent IDs. Each turn gets the provider's text, a `Speaker N` label, and start and end times in seconds from the excerpt start. The owner confirms speaker roles through the Session API.

The [transcription job handler](transcription_worker/jobs.py) reports `transcribing`, downloads the prepared audio, and stores a non-empty array of turns with unique IDs at `transcripts/{job_id}.json`. It then reports `waiting_role_confirmation` with `data.transcript_key` and `data.audio_key`. If reporting fails after storage, a later attempt reuses the valid stored transcript and republishes the ready event. An invalid transcript reports `failed`, and storage or publication errors propagate to the caller.

The [transcription consumer](transcription_worker/__main__.py) rejects malformed deliveries and allows three attempts for processing failures. Exhausted Deepgram failures include a reason such as request rejection with the HTTP status code, connection failure, or an invalid response. It acknowledges a delivery after RabbitMQ confirms its replacement or final event. An unconfirmed event at the attempt limit leaves the delivery unacknowledged for redelivery.

The local suite passed 138 tests with live infrastructure checks excluded, including remote exporter wiring with a test exporter, cache spans, queue timing, and the recording rehearsal script. The standalone media-to-playback test also checks span parentage across all four services and role confirmation after an API restart. A live rehearsal confirmed the full job trace in New Relic EU. The dedicated opt-in Compose test for trace timing still awaits a run.

A live Deepgram smoke test used a 42.7-second synthetic dialogue submitted through Requestly. The transcript returned six turns with ordered timestamps and two speaker labels, and the job reached `waiting_role_confirmation`. Deepgram grouped the first exchange under one speaker label. The later exchanges distinguished the two voices, so speaker boundaries should be reviewed before analysis.

The first live OpenRouter job with Gemma reached `analyzing` and reported a provider failure after three attempts. The rebuilt API and Analysis Worker then processed the same six synthetic turns with `meta/muse-ember-1.1:free`. The job reached `completed` with two findings, three follow-up questions, and seven evidence references across three client turns. Each reference matched the stored speaker, text, and time range. The test checked the expected timestamps in the generated playback URLs.

### Manual topic search demo

Start the stack with `USE_MOCK_DEEPGRAM=true USE_MOCK_LLM=true docker compose up --build -d`. In Requestly, submit two distinct media excerpts with different titles as the same owner, confirm the speaker roles for both, and wait for completion. Open one result to see its `topics` and moments. Send an authenticated `GET /sessions/topics/search` with `topic=Mock finding` in the query parameters. Both demo titles should appear with their moments. Open a moment's playback reference and request a signed link as in the media demo. Repeat the search with the second user's token and check that the first user's titles are absent. The second user's own matching sessions can appear.

### Session API trace privacy

The [request middleware](session_api/tracing.py) uses the OpenTelemetry SDK and selects only the HTTP method, route template, response code, and span timing. Request and response payloads, headers, raw URLs, query parameters, and exception details are excluded. An unmatched route has a generic span name. The [trace privacy test](tests/test_trace_privacy.py) inspects actual exported spans from transcript submission and reads, signed link issuance and playback, authentication failure, and an unhandled server error.

```bash
python -m pytest -q tests/test_trace_privacy.py
```

For local API console export, set `SESSION_TRACE_CONSOLE=true` in `.env` and run `docker compose up --build -d session-api`. The isolated recovery test enables console export and checks API output before and after restart for playback spans and the absence of bearer tokens, transcript text, and the playback signature.

### Local worker traces

Set `WORKER_TRACE_CONSOLE=true` in `.env` and apply it with `docker compose up --build -d`. Run `docker compose logs media-worker transcription-worker analysis-worker` to inspect the spans. Each received job attempt records `job.id`, `job.stage`, and its processing duration under the worker's service name. Media preparation and quote clipping have separate stage names. Failures set the span status to error, including failures the worker reports through a job event. Spans carry no exception messages, request payloads, transcript text, or private links.

```bash
python -m pytest -q tests/test_worker_tracing.py tests/test_trace_privacy.py
```

Enable both `SESSION_TRACE_CONSOLE=true` and `WORKER_TRACE_CONSOLE=true` to follow the same trace ID from submission through worker processing and the Session API's `job.events` spans. The dispatch span for role confirmation is named `confirm_roles`. When queue timing is valid, the `analyzing` span records `job.enqueued_at_ms`, `job.received_at_ms`, and their difference as `job.queue_wait_ms`. The timestamps come from service wall clocks immediately before publication and at the start of the worker's delivery callback. The worker omits negative readings.

### New Relic trace export

Set `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and `OTEL_EXPORTER_OTLP_TRACES_HEADERS` in the Git-ignored `.env` and apply the settings with `docker compose up --build -d`. The endpoint includes `/v1/traces`. US accounts use `https://otlp.nr-data.net/v1/traces` and EU accounts use `https://otlp.eu01.nr-data.net/v1/traces`. Set the header value to `api-key=<ingest-license-key>` with the key for the same account. Compose passes the settings to the API and all three workers. The SDK sends spans in batches and console export can be enabled simultaneously. An empty endpoint disables remote export. [New Relic OTLP endpoint](https://docs.newrelic.com/docs/opentelemetry/best-practices/opentelemetry-otlp/)

### Rehearse the video demonstration

Start the stack with console trace export enabled and set both test user tokens and the clip signing key in `.env`. Use a fresh pre-cut rehearsal clip with two speakers. Save the clip intended for recording for its first submission during the video. The rehearsal uses the provider settings currently loaded into Compose.

```bash
SESSION_TRACE_CONSOLE=true WORKER_TRACE_CONSOLE=true docker compose up -d --wait
python -m scripts.rehearse_demo "/path/to/rehearsal.wav" --restart-stack
```

The [rehearsal script](scripts/rehearse_demo.py) pauses the Analysis Worker, uploads the clip, and prompts for the client label. Use `--client-speaker "Speaker 1"` if you have already checked the labels for this clip. The script resumes the worker, checks citations and signed WAV playback, saves a bookmark, and checks for two `404` responses as the second user. It repeats the upload to check both cache hits and prints the original and repeat trace IDs from console export. Open those IDs in New Relic to verify remote visibility.

The live rehearsal used a fresh 51.7-second synthetic dialogue. Deepgram produced two speaker labels, the Analysis Worker finished the same job with four distinct playable quotes, and the local trace recorded a 5,593 ms queue wait after role confirmation. The repeat submission reused both stored artifacts. The job, result, bookmark, and signed WAV playback passed the Compose restart check, along with owner isolation.

A second rehearsal kept Compose running. The local Analysis Worker log recorded the `analyzing` span under the original trace as a child of `confirm_roles`, with a 5,448 ms queue wait. The span was absent from the New Relic query. The running worker had the EU endpoint and license header configured, and its logs contained no export error for the run. A synthetic consumer span sent from the Analysis Worker container through the same exporter configuration received HTTP `200` with zero rejected spans. The exact reason the rehearsal span is missing remains unconfirmed.

A later live rehearsal confirmed media processing, transcription, role confirmation, analysis, quote clipping, and completion under one trace ID in New Relic EU. The `analysis-worker` span recorded `job.queue_wait_ms = 5391`, matching the local console span.

With `--restart-stack`, the script restarts the Compose project with its named volumes and checks that the job, result, bookmark, WAV, and access controls persist. Omit the flag to keep the stack running throughout the rehearsal. To also check topic search against two already completed sessions, add `--topic "work" --topic-job JOB_1 --topic-job JOB_2`. For recording, present the requests in Requestly and compare your own reading of two exchanges with the model output.

### Profile local analysis

Run the profiling script from the project root. It calls the analysis function directly with a fixed synthetic transcript and `MockAnalysisModel`. This exercises exchange construction, proposal validation, evidence verification, and playback URL assembly without network calls. The script reports the median runtime per analysis from unprofiled timing samples, then prints the `cProfile` report sorted by cumulative time. The result hash supports comparisons, and `--result` saves the JSON for a byte-for-byte comparison. [Profiling script](scripts/profile_analysis.py)

```bash
python -m scripts.profile_analysis --turns 300 --iterations 50 --repeat 7
```

On Python 3.14.0, comparing the same script against commit `237b2dd` and the playback URL reuse change, calls to `build_youtube_quote_url` fell from 5,000 to 2,500 per 50-analysis profile. Across three runs per version, the median analysis time ranged from 1.488 to 1.524 ms before the change and 1.122 to 1.133 ms after it. The output JSON matched byte for byte. These times describe the local synthetic workload.

Run the local automated suite from the project root:

```bash
python -m pytest -q tests/test_transcriber.py tests/test_transcription_jobs.py tests/test_media_ffmpeg.py tests/test_media_jobs.py tests/test_media_consumer.py tests/test_analysis.py tests/test_analysis_consumer.py tests/test_analysis_jobs.py tests/test_analysis_verifier.py tests/test_session_submission.py tests/test_session_events_consumer.py tests/test_schemas.py
```

Run the [media-to-playback test](system_tests/test_media_to_playback.py) and the [provider contract test](system_tests/test_provider_contracts.py) explicitly. The default pytest test path is `tests/`, so normal test runs omit `system_tests/`. The provider contract test uses a synthetic WAV and simulated responses to verify Deepgram turn mapping, the OpenRouter free-model request and format retry, and the rejection of unsupported or therapist-only citations. It runs without containers or API keys.

```bash
python -m pytest -q system_tests/test_media_to_playback.py system_tests/test_provider_contracts.py
```

### Compose recovery test

Run the [recovery test](system_tests/test_compose_recovery.py) with Docker running:

```bash
RUN_COMPOSE_RECOVERY=1 python -m pytest -q system_tests/test_compose_recovery.py
```

The test starts the stack with `up --build -d` under a unique Compose project name. The [test override](system_tests/compose.recovery.yaml) enables the mock providers, leaves the infrastructure ports internal, and assigns the Session API an available localhost port. Each run uses fresh named volumes. It checks the pending RabbitMQ message while the Analysis Worker is stopped, then checks the queue wait and matches the dispatch, analysis, and completion spans to the same job and trace. It also checks that the transcript, result, and 0.9-second WAV survive a normal `down` and startup. After the assertions, cleanup removes the temporary project's containers, volumes, and locally built service images.

[API routes](session_api/main.py) · [SQLite persistence](session_api/db.py) · [Event consumer](session_api/events_consumer.py) · [FFmpeg interface](media_worker/ffmpeg.py) · [Submission tests](tests/test_session_submission.py)

Update the roadmap, current capabilities, verification status, and next task in the same change that advances the project. When a queue, field, file format, or status transition changes, update the affected contracts and tests alongside the implementation.
