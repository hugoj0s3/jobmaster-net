<script lang="ts">
    import { page } from "$app/state";
    import { JobMasterConfigUtil } from "$lib/api/job-master-config-util";
    import AppLogo from "$lib/components/AppLogo.svelte";

    // mobileOpen: below md the sidebar is an off-canvas drawer opened from the header's menu button.
    let { mobileOpen = false, onClose = () => {} }: { mobileOpen?: boolean; onClose?: () => void } = $props();

    // Hover-to-expand is for a mouse only: on touch, a tap fires pointerenter with no matching
    // pointerleave, which left the sidebar stuck expanded and squeezed the page to nothing.
    let isHovered = $state(false);
    let expanded = $derived(isHovered || mobileOpen);

    const menuItems = [
        { name: "Dashboard", path: "/", iconClass: "fa-solid fa-gauge-high" },
        { name: "Jobs", path: "/jobs", iconClass: "fa-solid fa-gears" },
        { name: "Recurring Schedules", path: "/recurring-schedules", iconClass: "fa-solid fa-clock" },
        { name: "Hosts", path: "/hosts", iconClass: "fa-solid fa-server" },
        { name: "Workers", path: "/workers", iconClass: "fa-solid fa-microchip" },
        { name: "Buckets", path: "/buckets", iconClass: "fa-solid fa-layer-group" },
        { name: "Agent Connections", path: "/agent-connections", iconClass: "fa-solid fa-plug" },
    ];

    function resolveHref(path: string) {
        const cluster = page.params.cluster;
        return JobMasterConfigUtil.resolveHref(path, cluster);
    }
</script>

{#if mobileOpen}
    <!-- Backdrop for the mobile drawer -->
    <button
            type="button"
            aria-label="Close menu"
            class="fixed inset-0 z-40 bg-black/40 md:hidden"
            onclick={onClose}
    ></button>
{/if}

<aside
        class="
        h-dvh md:h-screen
        bg-base-200
        border-r border-base-300
        transition-all duration-300
        flex flex-col
        shrink-0
        fixed inset-y-0 left-0 z-50 w-64
        md:z-50 md:translate-x-0
        {mobileOpen ? 'translate-x-0 shadow-2xl' : '-translate-x-full'}
        {isHovered ? 'md:w-64 md:shadow-2xl' : 'md:w-20'}
    "
        onpointerenter={(e) => { if (e.pointerType === "mouse") isHovered = true; }}
        onpointerleave={(e) => { if (e.pointerType === "mouse") isHovered = false; }}
>
    <!-- Logo -->
    <a href={resolveHref("/")} onclick={onClose} class="h-20 flex items-center px-4 overflow-hidden border-b border-base-300 cursor-pointer">
        <div class="flex items-center min-w-[50px]">
            <AppLogo class="h-10 w-10 shrink-0 transition-transform duration-300 {expanded ? '-rotate-12' : ''}" />
        </div>

        {#if expanded}
            <div class="ml-3 animate-in fade-in slide-in-from-left-2 duration-300">
                <h1 class="text-xl tracking-tighter leading-none flex items-baseline">
                    <span class="font-light text-base-content">Job</span>
                    <span class="font-extrabold text-base-content">Master</span>
                </h1>
                <p class="text-[9px] font-mono opacity-40 tracking-widest mt-1 font-bold">
                    .net orchestrator
                </p>
            </div>
        {/if}
    </a>

    <!-- Navigation -->
    <nav class="flex-1 px-3 space-y-1.5 mt-6">
        {#each menuItems as item}
            <a
                    href={resolveHref(item.path)}
                    onclick={onClose}
                    class="
                    flex items-center
                    h-12 px-3
                    rounded-xl
                    hover:bg-base-300
                    active:bg-primary
                    group
                    transition-colors
                "
            >
                <div
                        class="
                        min-w-[32px]
                        flex justify-center
                        text-base-content/50
                        group-hover:text-primary
                        transition-colors
                    "
                >
                    <i class="{item.iconClass} text-lg"></i>
                </div>

                {#if expanded}
                    <span
                            class="
                            ml-4
                            font-mono font-bold text-[11px]
                            tracking-wider
                            whitespace-nowrap
                            animate-in fade-in
                            text-base-content/80
                            group-hover:text-base-content
                        "
                    >
                        {item.name}
                    </span>
                {/if}
            </a>
        {/each}
    </nav>
</aside>

<!-- Reserves the collapsed sidebar's width on desktop; when expanded the sidebar overlays the page instead of
     pushing it. On mobile the sidebar is an off-canvas drawer and takes no space. -->
<div class="hidden md:block shrink-0 w-20"></div>
