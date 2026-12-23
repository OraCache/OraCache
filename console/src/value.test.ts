import { describe, expect, it } from 'vitest';
import { detect, encodeValue, formatJSON, present, revision } from './value';

describe('cache data encoding', () => {
  it('preserves an unsigned 64-bit revision without a numeric conversion', () => {
    expect(revision('18446744073709551615')).toBe('18446744073709551615');
    expect(() => revision('18446744073709551616')).toThrow();
  });
  it('preserves opaque bytes in the hex editor', () => {
    const encoded = encodeValue('00 ff 80', 'Hex');
    expect(encoded).toBe('AP+A');
    expect(detect(encoded)).toBe('Hex');
    expect(present(encoded, 'Hex')).toBe('00 ff 80');
  });
  it('validates JSON without reserializing exact numbers or whitespace', () => {
    const value = '{ "id": 18446744073709551615 }';
    expect(present(encodeValue(value, 'JSON'), 'JSON')).toBe(value);
    expect(() => encodeValue('{', 'JSON')).toThrow();
    expect(formatJSON(value)).toBe('{\n  "id": 18446744073709551615\n}');
  });
});
