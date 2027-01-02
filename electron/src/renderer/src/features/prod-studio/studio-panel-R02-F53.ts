export default {
  fields: [
    { name: 'audio_b64', label: 'gallery.upload', kind: 'file' },
    { name: 'reference_text', label: 'segment.text' },
    { name: 'standard', choices: ['ACX', 'EBU_R128'] },
    { name: 'target_lufs', kind: 'number', min: -23, max: -16, step: 7, initial: -23 },
  ],
  playback: true,
};
