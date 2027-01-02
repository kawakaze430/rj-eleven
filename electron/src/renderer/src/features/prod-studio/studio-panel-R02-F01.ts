export default {
  fields: [
    { name: 'text', label: 'segment.text' },
    { name: 'voice_profile_id', label: 'segment.voice' },
    { name: 'language_code', label: 'clone.language' },
    { name: 'sample_rate_hz', kind: 'number', min: 8000, max: 48000, initial: 24000 },
  ],
  playback: true,
};
