import commonjs from '@rollup/plugin-commonjs';
import resolve from '@rollup/plugin-node-resolve';
import typescript from '@rollup/plugin-typescript';
import { builtinModules } from 'node:module';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

export default {
  input: 'amp/plugin.ts',
  output: { file: 'dist/plugin.js', format: 'esm' },
  // The runtime provides Node built-ins; @ampcode/plugin is only imported for types.
  external: (id) => id.startsWith('node:') || builtinModules.includes(id),
  plugins: [
    {
      name: 'syntax-wasm',
      generateBundle() {
        const licenses = [];
        for (const name of [
          'web-tree-sitter',
          'tree-sitter-c',
          'tree-sitter-cpp',
          'tree-sitter-python',
          'tree-sitter-rust',
        ]) {
          const fileName = `${name}.wasm`;
          const url = import.meta.resolve(`${name}/${fileName}`);
          this.emitFile({
            type: 'asset',
            fileName,
            source: readFileSync(fileURLToPath(url)),
          });
          licenses.push(`${name}\n\n${readFileSync(new URL('./LICENSE', url), 'utf8')}`);
        }
        this.emitFile({
          type: 'asset',
          fileName: 'syntax-LICENSES.txt',
          source: licenses.join('\n\n'),
        });
      },
    },
    typescript({
      include: ['core/**/*.ts', 'c-to-rust/**/*.ts', 'redisearch/**/*.ts', 'amp/**/*.ts'],
      exclude: ['**/test/**'],
      noEmit: false,
      outDir: 'dist',
    }),
    resolve({ exportConditions: ['node'], preferBuiltins: true }),
    commonjs(),
  ],
  onwarn(warning, warn) {
    if (warning.code === 'CIRCULAR_DEPENDENCY' && warning.ids?.[0].includes('node_modules')) return;
    warn(warning);
  },
};
