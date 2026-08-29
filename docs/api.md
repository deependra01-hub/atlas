# AtlasFlow API

The API service exposes a REST surface for workflow registration, execution lifecycle management, worker inspection, and system health.

## Base URL

- Local development: `http://localhost:8080`

## Endpoints

### Workflows

- `POST /api/v1/workflows`
- `GET /api/v1/workflows`
- `GET /api/v1/workflows/{workflowID}`

### Executions

- `POST /api/v1/workflows/{workflowID}/executions`
- `GET /api/v1/executions/{executionID}`
- `GET /api/v1/executions/{executionID}/tasks`
- `GET /api/v1/executions/{executionID}/events`
- `POST /api/v1/executions/{executionID}/cancel`

### Workers and health

- `GET /api/v1/workers`
- `GET /api/v1/system/health`
- `GET /health/live`
- `GET /health/ready`

## Example workflow definition

```json
{
  "name": "video-processing",
  "version": 1,
  "tasks": [
    { "id": "validate", "type": "validate-file" },
    { "id": "transcode", "type": "transcode-video", "depends_on": ["validate"] },
    { "id": "thumbnail", "type": "generate-thumbnail", "depends_on": ["transcode"] },
    { "id": "analysis", "type": "ai-analysis", "depends_on": ["transcode"] },
    { "id": "store", "type": "store-result", "depends_on": ["thumbnail", "analysis"] }
  ]
}
```

## Example execution start

```json
{
  "input": {
    "video": "sample.mp4"
  }
}
```

