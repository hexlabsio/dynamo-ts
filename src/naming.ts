import * as crypto from 'crypto';

// Shared by every builder, as the values of separate builders can end up in the same expression
let lastName = 0;

export class AttributeNamer {
  static nameFor(name: string): string {
    return crypto.createHash('md5').update(name).digest('hex');
  }
  static uniqueName(): string {
    lastName += 1;
    return `_${lastName}`;
  }
}
