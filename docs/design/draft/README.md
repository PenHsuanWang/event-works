# Review-only contract fixtures

NOT active OpenAPI, production configuration, migration or runtime code. Candidate API/profile/schema examples for PR03–05. `openapi-target.yaml` contains the intended business and ops paths; active contract stays [api/openapi.yaml](../../../api/openapi.yaml) until implementation. Draft JSON Schemas use 2020-12 (https://json-schema.org/draft/2020-12/). Load only trusted local refs; no network retrieval in runtime. These are reference pipeline examples, not universal payload schema. PR03/05 must validate actual transport and event bytes with selected tools; draft schema validation does not establish integration. Config YAML is intentionally not a supported runtime file. All names and content synthetic.

- [Target API](openapi-target.yaml)
- [Input schema](input-v1.schema.json), [output schema](output-v1.schema.json), [event envelope schema](event-v1.schema.json)
- [Request example](request.json), [event example](event.json), [draft YAML profile](profile.example.yaml), [strict JSON business config example](business-config.example.json)
