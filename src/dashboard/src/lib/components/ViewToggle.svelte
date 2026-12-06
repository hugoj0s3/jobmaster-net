<script lang="ts">
    import { onMount } from "svelte";
    import { ListViewPreference, type ListView } from "$lib/helper/list-view-preference";

    // pageKey: remembers the choice per list page. view: bind it to switch the page's layout.
    let { pageKey, view = $bindable(ListViewPreference.initial(pageKey)) }: { pageKey: string; view?: ListView } = $props();

    // Follow the screen size until the user picks a view themselves.
    onMount(() =>
        ListViewPreference.onScreenChange((automatic) => {
            if (ListViewPreference.stored(pageKey) === null) view = automatic;
        })
    );

    function choose(next: ListView) {
        view = next;
        ListViewPreference.store(pageKey, next);
    }
</script>

<div class="join" role="group" aria-label="Layout">
    <button
            type="button"
            class="btn btn-xs join-item {view === 'table' ? 'btn-active' : 'btn-ghost'}"
            aria-pressed={view === "table"}
            title="Table view"
            onclick={() => choose("table")}
    >
        <i class="fa-solid fa-table-list"></i>
        <span class="sr-only">Table view</span>
    </button>
    <button
            type="button"
            class="btn btn-xs join-item {view === 'cards' ? 'btn-active' : 'btn-ghost'}"
            aria-pressed={view === "cards"}
            title="Card view"
            onclick={() => choose("cards")}
    >
        <i class="fa-solid fa-grip"></i>
        <span class="sr-only">Card view</span>
    </button>
</div>
