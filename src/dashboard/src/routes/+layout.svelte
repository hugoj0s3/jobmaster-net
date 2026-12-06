<!-- src/routes/+layout.svelte -->
<script lang="ts">
    import "../app.css";
    import {onMount} from "svelte";
    import { page } from "$app/state";
    import { goto } from "$app/navigation";
    import Login from "$lib/components/Login.svelte";
    import Sidebar from "$lib/components/Sidebar.svelte";
    import AppLogo from "$lib/components/AppLogo.svelte";

    import {resolveThemeId, setStoredTheme} from "$lib/theme-helper";
    import { AuthRetentionUtil } from "$lib/api/auth-retention-util";
    import { JobMasterConfigUtil } from "$lib/api/job-master-config-util";
    import { ApiClientUtil } from '$lib/api/api-client-util';

    let {children} = $props();

    // The OAuth callback page must render (and run its own onMount) regardless of login
    // state — without this bypass, the gating below would show the Login screen on top of
    // it instead, since isLoggedIn starts false and this page is exactly what completes login.
    let isOAuthCallbackPath = $derived(
        page.url.pathname.replace(/\/+$/, "").split("/").pop() === "oauth-callback"
    );

    let config = $state<any>(null);
    let isLoggedIn = $state(false);
    let currentCluster = $state<any>(null);
    let currentTheme = $state<any>(null);
    let signedInAs = $state<string | null>(null);
    let mobileNavOpen = $state(false);

    // Close the mobile drawer whenever the route changes (back/forward, links outside the sidebar).
    $effect(() => {
        page.url.pathname;
        mobileNavOpen = false;
    });

    onMount(async () => {
        config = await JobMasterConfigUtil.loadConfig();
        if (config.auth?.enabled != true) isLoggedIn = true;

        const credentials = await AuthRetentionUtil.getCredentials();
        if (!credentials) {
            isLoggedIn = false;
            signedInAs = null;
            return;
        }

        const isValidCredentials = await ApiClientUtil.ValidateCredentials(credentials, fetch);
        if (!isValidCredentials) {
            isLoggedIn = false;
            signedInAs = null;
            return;
        }

        signedInAs = credentials.displayName ?? null;
        isLoggedIn = true;
    });

    function getUrlClusterIdFromPathname(pathname: string) {
        const parts = pathname.split("/").filter(Boolean);
        for (const part of parts) {
            const cluster = config?.clusters?.find((c: any) => c.id.toLowerCase() === part.toLowerCase());
            if (cluster) return cluster.id;
        }
        return null;
    }

    function getPathAfterCluster() {
        const base = JobMasterConfigUtil.getBasePath();
        const baseParts = base.split("/").filter(Boolean);
        const parts = page.url.pathname.split("/").filter(Boolean);
        
        let filtered = parts;
        if (baseParts.length > 0 && parts.slice(0, baseParts.length).every((p, idx) => p.toLowerCase() === baseParts[idx].toLowerCase())) {
            filtered = parts.slice(baseParts.length);
        }
        
        if (filtered.length > 0) {
            const first = filtered[0];
            const isCluster = config?.clusters?.some((c: any) => c.id.toLowerCase() === first.toLowerCase()) === true;
            if (isCluster) {
                filtered = filtered.slice(1);
            }
        }
        
        return `/${filtered.join("/")}`;
    }

    function handleClusterChange(id: string) {
        const after = getPathAfterCluster();
        const next = after === "/" ? "/dashboard" : after;
        window.location.href = JobMasterConfigUtil.resolveHref(next, id);
    }

    $effect(() => {
        if (!config?.clusters?.length) return;

        const urlClusterId = getUrlClusterIdFromPathname(page.url.pathname);
        
        let clusterFound = null;
        if (urlClusterId) {
            const urlClusterIdLower = urlClusterId.toLowerCase();
            clusterFound = config.clusters.find((c: any) => (c.id ?? "").toLowerCase() === urlClusterIdLower);
        }

        if (!urlClusterId || !clusterFound) {
            currentCluster = null;

            const defaultThemeId = config?.themeConfigs?.primaryThemeId ?? "jobmaster-light";
            if (currentTheme?.id !== defaultThemeId) {
                applyTheme(defaultThemeId, false);
            }
            return;
        }
        
        const nextCluster = clusterFound ?? config.clusters[0] ?? null;
        if (!nextCluster) return;

        if (currentCluster?.id !== nextCluster.id) {
            currentCluster = nextCluster;
            const themeId = resolveThemeId(nextCluster.id, config);
            applyTheme(themeId);
        }

        if (!clusterFound) {
            const after = getPathAfterCluster();
            const next = after === "/" ? "/dashboard" : after;
            const target = JobMasterConfigUtil.resolveHref(next, nextCluster.id);

            if (page.url.pathname !== target) {
                void goto(target, { replaceState: true, keepFocus: true, noScroll: true });
            }
        }
    });

    // The theme picker's preview buttons scope data-theme to themselves so each shows its own
    // colors (see applyTheme's own data-theme/color handling below) -- but radius/font overrides
    // are a site-wide JobMaster baseline applied via inline style on <html>, which a button's own
    // [data-theme=X] DaisyUI rule (more specific to the button itself than an inherited value from
    // an ancestor) would otherwise win over, e.g. Cupcake's native large corner radius showing up
    // in its swatch even though selecting Cupcake for real keeps JobMaster's flatter radius. Forcing
    // the same radius vars inline on each button, same as applyStyleOverrides does at the root,
    // keeps every swatch's shape consistent with what actually gets applied.
    let primaryTheme = $derived(config?.themeConfigs?.themes?.find((t: any) => t.id === config?.themeConfigs?.primaryThemeId));
    function previewRadiusStyle(): string {
        const so = primaryTheme?.styleOverrides;
        const box = so?.borderRadiusBox ?? "0.5rem";
        const selector = so?.borderRadiusBtn ?? "0.5rem";
        const field = so?.borderRadiusBadge ?? "0.25rem";
        return `--radius-box:${box};--radius-selector:${selector};--radius-field:${field};`;
    }

    const themeVarMap: Record<string, string> = {
        logo: "--color-logo",
        logoContent: "--color-logo-content",
        primary: "--color-primary",
        primaryContent: "--color-primary-content",
        secondary: "--color-secondary",
        secondaryContent: "--color-secondary-content",
        accent: "--color-accent",
        accentContent: "--color-accent-content",
        neutral: "--color-neutral",
        neutralContent: "--color-neutral-content",
        base100: "--color-base-100",
        base200: "--color-base-200",
        base300: "--color-base-300",
        baseContent: "--color-base-content",
        info: "--color-info",
        infoContent: "--color-info-content",
        success: "--color-success",
        successContent: "--color-success-content",
        warning: "--color-warning",
        warningContent: "--color-warning-content",
        error: "--color-error",
        errorContent: "--color-error-content",
    };

    const injectedFontUrls = new Set<string>();

    function injectFontUrl(url: string) {
        if (injectedFontUrls.has(url)) return;
        const link = document.createElement('link');
        link.rel = 'stylesheet';
        link.href = url;
        document.head.appendChild(link);
        injectedFontUrls.add(url);
    }

    // DaisyUI v5 theme variables (renamed from v4 --rounded-* to --radius-*)
    const styleVarList = [
        "--font-sans", "--font-mono",
        "--radius-box", "--radius-selector", "--radius-field",
        "--size-selector", "--size-field", "--border", "--depth", "--noise",
    ];

    const darkBaseThemes = new Set([
        "dark", "synthwave", "halloween", "forest", "aqua", "black",
        "luxury", "dracula", "business", "night", "coffee", "dim",
        "sunset", "jobmaster-dark",
    ]);

    function applyTheme(themeId: string, persistForCluster = false) {
        const themes = config?.themeConfigs?.themes;
        let theme = themes?.find((t: any) => t.id === themeId);

        if (!theme) {
            const fallbackId = config?.themeConfigs?.primaryThemeId ?? "jobmaster-light";
            theme = themes?.find((t: any) => t.id === fallbackId) ?? themes?.[0];
        }

        if (!theme) return;

        currentTheme = theme;
        const base = theme.baseTheme ?? "jobmaster-light";

        const root = document.documentElement.style;
        Object.values(themeVarMap).forEach(cssVar => root.removeProperty(cssVar));
        styleVarList.forEach(cssVar => root.removeProperty(cssVar));

        document.documentElement.setAttribute("data-theme", base);
        document.documentElement.style.colorScheme = darkBaseThemes.has(base) ? "dark" : "light";

        // Primary theme StyleOverrides are the site-wide baseline (fonts, radii, etc.).
        // Apply them first so every theme inherits them, even color-only themes.
        const primaryTheme = themes?.find((t: any) => t.id === config?.themeConfigs?.primaryThemeId);
        if (primaryTheme?.styleOverrides) applyStyleOverrides(primaryTheme.styleOverrides, root);

        if (theme.colorOverrides) {
            for (const [key, value] of Object.entries(theme.colorOverrides)) {
                if (!value) continue;
                const cssVar = themeVarMap[key];
                if (cssVar) root.setProperty(cssVar, value as string);
            }
        }

        // Current theme's StyleOverrides (if any) override the primary baseline.
        if (theme.styleOverrides && theme.id !== primaryTheme?.id) {
            applyStyleOverrides(theme.styleOverrides, root);
        }

        if (persistForCluster && currentCluster?.id) {
            setStoredTheme(currentCluster.id, themeId);
        }

        updateFavicon();
    }

    function applyStyleOverrides(so: any, root: CSSStyleDeclaration) {
        if (so.fontUrlSans)            injectFontUrl(so.fontUrlSans);
        if (so.fontFamilySans?.length) root.setProperty("--font-sans",       so.fontFamilySans.join(", "));
        if (so.fontUrlMono)            injectFontUrl(so.fontUrlMono);
        if (so.fontFamilyMono?.length) root.setProperty("--font-mono",       so.fontFamilyMono.join(", "));
        // DaisyUI v5 radius vars. Always set via inline style so every theme
        // uses the same values — per-theme DaisyUI CSS never wins over inline.
        root.setProperty("--radius-box",      so.borderRadiusBox  ?? "0.5rem");
        root.setProperty("--radius-selector", so.borderRadiusBtn  ?? "0.5rem");
        root.setProperty("--radius-field",    so.borderRadiusBadge ?? "0.25rem");
    }

    function updateFavicon() {
        const probe = document.createElement('div');
        probe.style.cssText = 'visibility:hidden;position:absolute;pointer-events:none';
        document.body.appendChild(probe);

        probe.style.backgroundColor = 'var(--color-logo)';
        const bg = getComputedStyle(probe).backgroundColor || '#111';

        probe.style.backgroundColor = 'var(--color-logo-content)';
        const fg = getComputedStyle(probe).backgroundColor || '#fff';

        document.body.removeChild(probe);

        const svg = `<svg viewBox="0 0 200 200" xmlns="http://www.w3.org/2000/svg">
  <rect x="10" y="10" width="180" height="180" rx="40" ry="40" fill="${bg}"/>
  <g stroke="${fg}" stroke-opacity="0.12" stroke-width="1.2" fill="none">
    <line x1="60" y1="30" x2="60" y2="170"/>
    <line x1="100" y1="30" x2="100" y2="170"/>
    <line x1="140" y1="30" x2="140" y2="170"/>
    <line x1="30" y1="60" x2="170" y2="60"/>
    <line x1="30" y1="100" x2="170" y2="100"/>
    <line x1="30" y1="140" x2="170" y2="140"/>
  </g>
  <g fill="${fg}" opacity="0.25">
    <circle cx="60" cy="60" r="3"/><circle cx="100" cy="60" r="3"/><circle cx="140" cy="60" r="3"/>
    <circle cx="60" cy="100" r="3"/><circle cx="140" cy="100" r="3"/>
    <circle cx="60" cy="140" r="3"/><circle cx="100" cy="140" r="3"/><circle cx="140" cy="140" r="3"/>
  </g>
  <text x="100" y="118" text-anchor="middle" font-family="system-ui,sans-serif" font-weight="800" font-size="72" letter-spacing="-2" fill="${fg}">JM</text>
</svg>`;

        let link = document.querySelector<HTMLLinkElement>('link[rel~="icon"]');
        if (!link) {
            link = document.createElement('link');
            link.rel = 'icon';
            link.type = 'image/svg+xml';
            document.head.appendChild(link);
        }
        link.href = `data:image/svg+xml,${encodeURIComponent(svg)}`;
    }


    async function logout() {
        AuthRetentionUtil.clear();
        isLoggedIn = false;
        signedInAs = null;
    }

    const routeTitles: Record<string, string> = {
        dashboard: "Dashboard",
        jobs: "Jobs",
        workers: "Workers",
        hosts: "Hosts",
        buckets: "Buckets",
        "recurring-schedules": "Recurring Schedules",
        "agent-connections": "Agent Connections",
    };

    function pageTitle(): string {
        if (!config) return "JobMaster";
        if (isOAuthCallbackPath) return "JobMaster | Signing In";
        if (!isLoggedIn) return "JobMaster | Sign In";
        if (!currentCluster) return "JobMaster | Select Cluster";

        const seg = getPathAfterCluster().split("/").filter(Boolean)[0] ?? "dashboard";
        const routeName = routeTitles[seg] ?? (seg.charAt(0).toUpperCase() + seg.slice(1));
        return `JobMaster | ${routeName}`;
    }
</script>

<svelte:head>
    <title>{pageTitle()}</title>
</svelte:head>

{#if isOAuthCallbackPath}
    {@render children()}

{:else if !config}
    <div class="flex h-screen items-center justify-center bg-base-200 text-base-content">
        <span class="loading loading-infinity loading-lg text-primary"></span>
    </div>

{:else if !isLoggedIn}
    <Login auth={config.auth} onLogin={(displayName: string | null) => { isLoggedIn = true; signedInAs = displayName; }}/>

{:else}
    {#if currentCluster}
        <div class="flex h-screen overflow-hidden bg-base-100 text-base-content">
            <Sidebar mobileOpen={mobileNavOpen} onClose={() => (mobileNavOpen = false)}/>

            <div class="flex-1 flex flex-col min-w-0">
                <!-- Left: where you are (cluster, environment and its appearance). Right: account menu (signed-in user, logout). -->
                <header class="h-14 border-b border-base-300 bg-base-100 flex items-center justify-between gap-2 px-2 md:pl-6 md:pr-8 shrink-0">
                    <div class="flex items-center gap-1 min-w-0">
                        <button
                                type="button"
                                class="btn btn-ghost btn-sm btn-square shrink-0 md:hidden"
                                aria-label="Open menu"
                                onclick={() => (mobileNavOpen = true)}
                        >
                            <i class="fa-solid fa-bars text-lg"></i>
                        </button>

                        <div class="dropdown min-w-0">
                            <button
                                    tabindex="0"
                                    class="btn btn-ghost btn-sm h-10 px-3 flex items-center gap-2 border border-base-300 bg-base-100 hover:bg-base-200 max-w-full"
                                    title="Cluster and appearance"
                            >
                                <span class="text-[13px] font-bold text-base-content truncate">{currentCluster?.id}</span>
                                {#if currentCluster?.environmentName}
                                    <span class="badge badge-primary badge-sm shrink-0">{currentCluster.environmentName}</span>
                                {/if}
                                <svg xmlns="http://www.w3.org/2000/svg" class="h-3 w-3 opacity-30 shrink-0" fill="none"
                                     viewBox="0 0 24 24" stroke="currentColor">
                                    <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"/>
                                </svg>
                            </button>

                            <!-- svelte-ignore a11y_no_noninteractive_tabindex -->
                            <ul
                                    tabindex="0"
                                    class="dropdown-content menu flex-nowrap p-2 shadow-2xl bg-base-200 rounded-box w-[min(28rem,calc(100vw-4rem))] mt-2 border border-base-300 z-[100] space-y-0.5 max-h-[32rem] overflow-y-auto"
                            >
                                <li class="menu-title text-[12px] font-black opacity-40">Cluster</li>
                                <div class="grid grid-cols-2 gap-1 p-2">
                                    {#each config.clusters as cluster}
                                        <li>
                                            <!-- For the currently active cluster, read currentTheme (a $state written by
                                                 applyTheme on every selection) instead of re-reading resolveThemeId's
                                                 sessionStorage lookup -- sessionStorage isn't a tracked reactive signal, so
                                                 an expression that only calls resolveThemeId never re-runs when the theme
                                                 changes, only on the next full reload. Every other cluster's card still
                                                 uses resolveThemeId since its own stored theme hasn't changed. -->
                                            <button
                                                    data-theme={cluster.id === currentCluster?.id ? (currentTheme?.baseTheme ?? resolveThemeId(cluster.id, config)) : resolveThemeId(cluster.id, config)}
                                                    style={previewRadiusStyle()}
                                                    class="flex flex-col items-start py-1.5 w-full bg-base-100 text-base-content border border-base-300 {currentCluster?.id === cluster.id ? 'ring-2 ring-primary' : ''}"
                                                    onclick={() => handleClusterChange(cluster.id)}
                                            >
                                                <span class="text-[12px] font-bold">{cluster.id}</span>
                                                {#if cluster.environmentName}
                                                    <span class="badge badge-primary badge-xs mt-0.5">{cluster.environmentName}</span>
                                                {/if}
                                            </button>
                                        </li>
                                    {/each}
                                </div>

                                <div class="divider my-0"></div>

                                <li class="menu-title text-[12px] font-black opacity-40">Appearance</li>
                                <div class="grid grid-cols-2 gap-1 p-2">
                                    {#each config.themeConfigs.themes as theme}
                                        <button
                                                data-theme={theme.baseTheme}
                                                style={previewRadiusStyle()}
                                                class="btn btn-xs font-mono text-[12px] bg-base-100 text-base-content border-base-300 {currentTheme?.id === theme.id ? 'ring-2 ring-primary' : ''}"
                                                onclick={() => applyTheme(theme.id, true)}
                                        >
                                            {theme.displayName}
                                        </button>
                                    {/each}
                                </div>
                            </ul>
                        </div>
                    </div>

                    <div class="dropdown dropdown-end shrink-0">
                        <button
                                tabindex="0"
                                class="btn btn-ghost btn-sm h-10 px-2 sm:px-3 flex items-center gap-1.5 border border-base-300 bg-base-100 hover:bg-base-200"
                                aria-label="Account"
                                title={signedInAs ? `Signed in as ${signedInAs}` : "Account"}
                        >
                            <i class="fa-regular fa-user opacity-60"></i>
                            {#if signedInAs}
                                <span class="hidden sm:inline text-[12px] font-semibold truncate max-w-[14rem]">{signedInAs}</span>
                            {/if}
                            <svg xmlns="http://www.w3.org/2000/svg" class="h-3 w-3 opacity-30 shrink-0" fill="none"
                                 viewBox="0 0 24 24" stroke="currentColor">
                                <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M19 9l-7 7-7-7"/>
                            </svg>
                        </button>

                        <!-- svelte-ignore a11y_no_noninteractive_tabindex -->
                        <ul
                                tabindex="0"
                                class="dropdown-content menu p-2 shadow-2xl bg-base-200 rounded-box w-[min(16rem,calc(100vw-1rem))] mt-2 border border-base-300 z-[100]"
                        >
                            {#if signedInAs}
                                <li class="menu-title text-[11px] font-normal text-base-content/50 truncate">
                                    <span class="truncate">Signed in as <span class="font-semibold text-base-content/80">{signedInAs}</span></span>
                                </li>
                            {/if}
                            <li>
                                <button type="button" class="text-error hover:bg-error/10 font-semibold" onclick={logout}>
                                    <i class="fa-solid fa-right-from-bracket"></i>
                                    Logout
                                </button>
                            </li>
                        </ul>
                    </div>
                </header>

                <main class="flex-1 overflow-y-auto md:pr-2 pt-2 pb-8 bg-base-100">
                    <div>
                        {@render children()}
                    </div>
                </main>
            </div>
        </div>
    {:else}
        <main class="flex min-h-screen items-center justify-center bg-base-200 text-base-content">
            <div class="mx-auto w-full max-w-md px-6">
                <div class="flex flex-col items-center text-center">
                    <div class="flex items-center gap-3">
                        <h1 class="text-3xl tracking-tight leading-none flex items-baseline">
                            <span class="font-light text-base-content">Job</span><span class="font-extrabold text-base-content">Master</span>
                        </h1>
                        <AppLogo class="h-11 w-11 -rotate-12" />
                    </div>
                    <p class="mt-2 text-sm text-base-content/60">Select a cluster to continue</p>
                </div>
                <div class="divider mt-8 mb-6"></div>
                <div class="space-y-3">
                    {#each config.clusters as cluster (cluster.id)}
                        <a
                            href={JobMasterConfigUtil.resolveHref("/", cluster.id)}
                            data-theme={resolveThemeId(cluster.id, config)}
                            style={previewRadiusStyle()}
                            class="btn btn-block justify-between bg-base-100 text-base-content border border-base-300 h-auto py-3"
                        >
                            <div class="flex flex-col items-start gap-1">
                                <div class="font-medium">{cluster.id}</div>
                                {#if cluster.environmentName}
                                    <span class="badge badge-primary badge-xs">{cluster.environmentName}</span>
                                {/if}
                            </div>
                            <svg xmlns="http://www.w3.org/2000/svg" class="h-5 w-5" fill="none" viewBox="0 0 24 24" stroke="currentColor">
                                <path stroke-linecap="round" stroke-linejoin="round" stroke-width="2" d="M9 5l7 7-7 7"/>
                            </svg>
                        </a>
                    {/each}
                </div>
                <p class="mt-10 text-center text-sm text-base-content/60">
                    {config.clusters.length} cluster{config.clusters.length !== 1 ? 's' : ''} available
                </p>
            </div>
        </main>
    {/if}
{/if}
