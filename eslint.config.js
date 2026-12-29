import globals from 'globals'
import pluginJs from '@eslint/js'

export default [
    {
        ignores: ['node_modules/**'],
    },
    {
        languageOptions: {
            ecmaVersion: 'latest',
            sourceType: 'module',
            globals: globals.node,
        },
    },
    pluginJs.configs.recommended,
    {
        rules: {
            'no-prototype-builtins': 'off',
            'no-unused-vars': ['error', { argsIgnorePattern: '^_' }],
        },
    },
]
