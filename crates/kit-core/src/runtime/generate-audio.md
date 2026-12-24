# Generate audio with ChatGPT Sound

Use `tool_search({query: "sound"})` and inspect the returned input schemas. Search for a specific tool by name if the list is incomplete. Only use tools from `openaiapps` with the `mcp_openaiapps_sound_` prefix. Sound uses the user's ChatGPT subscription. If unavailable, check `kit auth status openai` with the runtime's credential store and explain any access limitation.

## Choose a tool

- **Effects, ambience and original instrumental music:** use `generate_audio`. Describe the sound, timing and perspective in `caption.description`. For music, include mood, instruments and tempo. Do not request sung vocals, imitation of artists or recreations of protected songs.
- **Speech:** keep established voices. For an open role, check `list_voices` with `source: "voicecaster"` and audition candidates with `get_voice` and `include_preview: true` when supported. Ask permission before `create_voice`, which saves a voice. Render with `extend_audio`, a `voice_id` and the exact words in `transcript`. Describe delivery in the caption. Use timed transcript rows for speech you plan to extend.
- **Dialogue:** assign each speaker a distinct voice. Render each speaker separately, reuse their voice across lines and mix the takes locally. Generate any background separately.
- **Continuation:** use `extend_audio` with the previous clip's `source_state` handle, without `voice_id`. Describe the existing sound and next section together. Set `seconds` to the duration of new audio only.

Use tenths of a second. Keep each request within 180 seconds including the entire reference clip or voice sample. Follow the live schema for tighter limits.

## Submit once

After discovery, a five-second effect might look like this:

```runlet
return tool({
  name: "mcp_openaiapps_sound_generate_audio",
  args: {seconds: 5, caption: {description: "Two steel swords clash three times, with a final ring fading at five seconds. No speech or music."}},
  timeout_seconds: 1200
})
```

Never wrap generation or voice creation in a retry. A cancellation, timeout or lost response can still consume quota. For pending tasks, respect the suggested wait and use `get_audio_result` with the returned handle. After cancellation or timeout, check `list_generations` with `local_only: true` for the most recent pending handle in this session. Use `get_audio_result` to check its current status. If needed, use `list_generations` without that flag to search account history. Stop on a block or uncertain submission; do not generate a replacement.

Return the WAV File and share its local path. Keep task and continuation handles in this session. Do not expose signed URLs or private state. Check duration and report any quality warnings. Do not claim to have listened unless you did. Play the file only on request.
