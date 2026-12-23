export type Format = 'Text' | 'JSON' | 'Base64' | 'Hex' | 'Profile';

export function revision(input: string): string {
  if (!/^[0-9]+$/.test(input) || input.length > 20 || BigInt(input) > 18446744073709551615n) {
    throw new Error('Revision must fit an unsigned 64-bit integer.');
  }
  return BigInt(input).toString();
}

export function decodeBase64(data: string): Uint8Array {
  return Uint8Array.from(atob(data), c => c.charCodeAt(0));
}

function base64(value: Uint8Array): string {
  let string = '';
  for (const byte of value) string += String.fromCharCode(byte);
  return btoa(string);
}

export function encodeValue(value: string, format: Exclude<Format, 'Profile'>): string {
  switch (format) {
    case 'Base64': return base64(decodeBase64(value.trim()));
    case 'JSON':
      JSON.parse(value);
      return base64(new TextEncoder().encode(value));
    case 'Text': return base64(new TextEncoder().encode(value));
    case 'Hex': {
      const hex = value.replace(/\s/g, '');
      if (hex.length % 2 !== 0 || !/^[0-9a-f]*$/i.test(hex)) throw new Error('Hex requires complete byte pairs.');
      const result = Uint8Array.from(hex.match(/../g) ?? [], value => Number.parseInt(value, 16));
      return base64(result);
    }
  }
}

export function present(data: string, format: Exclude<Format, 'Profile'>): string {
  if (format === 'Base64') return data;
  const raw = decodeBase64(data);
  if (format === 'Hex') return Array.from(raw, b => b.toString(16).padStart(2, '0')).join(' ');
  const value = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(raw);
  if (format === 'JSON') {
    JSON.parse(value);
  }
  return value;
}

export function detect(data: string): Exclude<Format, 'Profile'> {
  try {
    present(data, 'Text');
  } catch { return 'Hex'; }
  try {
    present(data, 'JSON');
    return 'JSON';
  } catch { return 'Text'; }
}

// Tokenize only after validation so formatting preserves string escapes and numeric lexemes.
export function formatJSON(value: string): string {
  JSON.parse(value);
  const tokens = value.match(/"(?:[^"\\]|\\.)*"|[{}[\],:]|[^\s{}[\],:"]+/g) ?? [];
  let depth = 0;
  const indent = () => '\n' + '  '.repeat(depth);
  return tokens.map((token, index) => {
    const next = tokens[index + 1];
    const previous = tokens[index - 1];
    switch (token) {
      case '{': case '[':
        depth += 1;
        return token + (next === '}' || next === ']' ? '' : indent());
      case '}': case ']':
        depth -= 1;
        return (previous === '{' || previous === '[' ? '' : indent()) + token;
      case ',': return token + indent();
      case ':': return ': ';
      default: return token;
    }
  }).join('');
}
