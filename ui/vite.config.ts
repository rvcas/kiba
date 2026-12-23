import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite-plus';

const distDir = resolve(import.meta.dirname, '../internal/ui/dist');

export default defineConfig({
    lint: {
        ignorePatterns: ['dist/**', 'node_modules/**'],
        options: { denyWarnings: true, typeAware: true, typeCheck: true },
    },
    fmt: {
        printWidth: 120,
        tabWidth: 4,
        singleQuote: true,
        ignorePatterns: ['dist/**'],
    },
    plugins: [
        react(),
        tailwindcss(),
        {
            name: 'preserve-dist-gitkeep',
            closeBundle(err?: Error) {
                if (err) {
                    return;
                }
                writeFileSync(resolve(distDir, '.gitkeep'), '');
            },
        },
    ],
    build: {
        outDir: '../internal/ui/dist',
        emptyOutDir: true,
        sourcemap: false,
        chunkSizeWarningLimit: 900,
    },
    server: {
        port: 5173,
        strictPort: true,
        proxy: {
            '/v1': 'http://127.0.0.1:8080',
            '/healthz': 'http://127.0.0.1:8080',
            '/livez': 'http://127.0.0.1:8080',
            '/metrics': 'http://127.0.0.1:8080',
        },
    },
});
