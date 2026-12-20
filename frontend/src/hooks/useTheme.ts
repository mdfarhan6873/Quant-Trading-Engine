"use client";

import { useCallback, useSyncExternalStore } from "react";

export type ThemeName = "dark" | "light";

const STORAGE_KEY = "jini-theme";
const listeners = new Set<() => void>();

function readTheme(): ThemeName {
  return document.documentElement.classList.contains("dark") ? "dark" : "light";
}

function subscribe(callback: () => void) {
  listeners.add(callback);
  return () => {
    listeners.delete(callback);
  };
}

export function useTheme() {
  const theme = useSyncExternalStore<ThemeName>(subscribe, readTheme, () => "light");

  const setTheme = useCallback((next: ThemeName) => {
    document.documentElement.classList.toggle("dark", next === "dark");
    try {
      localStorage.setItem(STORAGE_KEY, next);
    } catch {
      // Private mode / storage disabled: theme still applies for this session
    }
    listeners.forEach((notify) => notify());
  }, []);

  const toggleTheme = useCallback(() => {
    setTheme(readTheme() === "dark" ? "light" : "dark");
  }, [setTheme]);

  return { theme, setTheme, toggleTheme };
}
