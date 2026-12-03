import { existsSync, readdirSync, readFileSync } from 'fs';
import { join } from 'path';

// The ES module build bundlers read (`module`): run `npm run build` first.
const dir = join(__dirname, '..', 'dist', 'esm');
const pkg = JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf8'));

(existsSync(dir) ? describe : describe.skip)('ESM build', () => {
  it('package.json points bundlers at it', () => {
    expect(pkg.module).toBe('./dist/esm/index.js');
    expect(pkg.main).toBe('./dist/index.js');
    expect(pkg.sideEffects).toBe(false);
  });

  it('has no CommonJS left (rxjs stays tree-shakeable)', () => {
    for (const f of readdirSync(dir).filter((n) => n.endsWith('.js'))) {
      const src = readFileSync(join(dir, f), 'utf8');
      expect({ f, require: /\brequire\(/.test(src), exports: /\bexports\./.test(src) }).toEqual({
        f,
        require: false,
        exports: false,
      });
    }
    expect(readFileSync(join(dir, 'index.js'), 'utf8')).toMatch(/export \{[^}]*createStore/);
  });
});
