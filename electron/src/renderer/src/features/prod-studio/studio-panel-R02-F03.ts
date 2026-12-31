export default {
  fields: [
    { name: 'session_name', label: 'workflows.name' },
    { name: 'text', label: 'segment.text' },
    { name: 'voice_profile_id', label: 'segment.voice' },
    { name: 'language_code', label: 'clone.language' },
    { name: 'emotion', choices: ['neutral', 'warm', 'urgent', 'calm', 'excited', 'whisper'] },
    {
      name: 'speaking_rate',
      label: 'clone.speed',
      kind: 'range',
      min: 0.5,
      max: 2,
      initial: 1,
      step: 0.05,
    },
    { name: 'pitch_semitones', kind: 'range', min: -12, max: 12, initial: 0, step: 0.25 },
    { name: 'energy_db', kind: 'range', min: -12, max: 12, initial: 0, step: 0.25 },
  ],
  playback: true,
};
