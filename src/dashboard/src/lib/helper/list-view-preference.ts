export type ListView = "table" | "cards";

// Below Tailwind's md breakpoint a wide table only fits by scrolling sideways, so phones get cards.
const WIDE_SCREEN_QUERY = "(min-width: 768px)";
const STORAGE_PREFIX = "jm_list_view:";

/**
 * Table or card layout for a list page. Until the user picks one with the toggle, it follows the screen
 * size; their pick is remembered per page in this browser.
 */
export class ListViewPreference {
    static stored(pageKey: string): ListView | null {
        try {
            const value = localStorage.getItem(STORAGE_PREFIX + pageKey);
            return value === "table" || value === "cards" ? value : null;
        } catch {
            return null;
        }
    }

    static store(pageKey: string, view: ListView): void {
        try {
            localStorage.setItem(STORAGE_PREFIX + pageKey, view);
        } catch {
            // Storage unavailable (private mode, quota): the choice just isn't remembered.
        }
    }

    static automatic(): ListView {
        if (typeof window === "undefined" || !window.matchMedia) return "table";
        return window.matchMedia(WIDE_SCREEN_QUERY).matches ? "table" : "cards";
    }

    static initial(pageKey: string): ListView {
        return ListViewPreference.stored(pageKey) ?? ListViewPreference.automatic();
    }

    /** Calls onChange when the screen crosses the breakpoint. Returns the unsubscribe function. */
    static onScreenChange(onChange: (view: ListView) => void): () => void {
        if (typeof window === "undefined" || !window.matchMedia) return () => {};
        const query = window.matchMedia(WIDE_SCREEN_QUERY);
        const listener = () => onChange(query.matches ? "table" : "cards");
        query.addEventListener("change", listener);
        return () => query.removeEventListener("change", listener);
    }
}
