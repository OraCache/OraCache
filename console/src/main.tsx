import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { BrowserRouter } from 'react-router';
import { App } from './app';
import { I18nProvider } from './i18n';
import './style.css';
import './console-shell.css';

const root = document.getElementById('root');
if (root === null) throw new Error('Console root is missing');
createRoot(root).render(<StrictMode><BrowserRouter><I18nProvider><App /></I18nProvider></BrowserRouter></StrictMode>);
