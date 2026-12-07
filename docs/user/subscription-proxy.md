# ChatGPT subscription through a proxy

Use this when a proxy holds the ChatGPT subscription accounts and Kit should send
its `openai-subscription` traffic there instead of to chatgpt.com. Kit then needs
no OpenAI login of its own: it sends only the proxy's token, never a ChatGPT
account ID, and the proxy chooses the account for each request.

Configure the proxy's Responses endpoint and a command that prints a token for it
in `~/.kit/config.toml`:

```toml
provider = "openai-subscription"

[inference_providers.openai-subscription]
endpoint = "https://proxy.example.com/llm/openai/v1/responses"
tokenCommand = ["proxy-cli", "auth", "token"]
```

- **`endpoint`** must be an HTTPS URL that ends in `/responses`. Kit sends
  responses there, over a WebSocket as it does with chatgpt.com. It reads the
  model list from the sibling `/models` URL, for example
  `https://proxy.example.com/llm/openai/v1/models`.
- The `/models` URL must answer in the ChatGPT subscription format, not the
  public OpenAI API's `data` list. Kit reads a `models` array. Each model has a
  `slug`, which is its identifier. The picker lists only the models with
  `"visibility": "list"`. The optional `context_window` gives a model's context
  size in tokens:

  ```json
  {"models": [{"slug": "gpt-5.4", "visibility": "list", "context_window": 272000}]}
  ```

- **`tokenCommand`** is a program and its arguments. Kit runs it without a shell,
  with no input, and uses what it prints to standard output, trimmed, as a bearer
  token. Sign the command in before you start Kit: Kit discards its standard
  error and cannot answer prompts. The command must exit within 30 seconds.

Kit reuses a token for up to 20 seconds, so the command must print tokens that
stay valid for at least 30 seconds. When the proxy refuses a token, Kit runs the
command again once before it reports the failure. Error messages name the command
but never include its output; run the command in a terminal to see why it failed.

This provider-level `tokenCommand` is valid only for `openai-subscription`, and
that provider does not accept a `workload` exchange. It prints a bearer token that
Kit sends to the proxy as is. For `openrouter` and `speakeasy`, use
[workload identity for inference](workload-inference.md) instead. There, a
`tokenCommand` nested under `workload` prints an assertion that Kit exchanges for
a token.

Model selection and request retries work as they do with chatgpt.com. `kit usage
openai` still reports the quota of Kit's own ChatGPT login, if there is one, not
of the proxy's accounts; check usage in the proxy instead.
