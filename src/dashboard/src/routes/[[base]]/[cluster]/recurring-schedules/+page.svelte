<script lang="ts">
	import { onMount, onDestroy } from "svelte";
	import { page } from "$app/stores";
	import { ApiClientUtil } from "$lib/api/api-client-util";
	import type { components } from "$lib/api/schema";
	import { JobStatusUtil, type JobStatusLabel } from "$lib/helper/job-status-util";
	import { RecurringSchedulesStatusUtil, type RecurringScheduleStatusLabel } from "$lib/helper/recurring-schedules-status-util";
	import Pager from "$lib/components/Pager.svelte";
	import ViewToggle from "$lib/components/ViewToggle.svelte";
	import { ListViewPreference, type ListView } from "$lib/helper/list-view-preference";
	import FilterDropdown from "$lib/components/filters/FilterDropdown.svelte";
	import FilterDropdownMulti from "$lib/components/filters/FilterDropdownMulti.svelte";
	import FilterContainer from "$lib/components/filters/FilterContainer.svelte";
	import FilterItem from "$lib/components/filters/FilterItem.svelte";
	import { RecurrenceExpressionTypeId } from "$lib/api/enums";
	import { RecurrenceExpressionUtil } from '$lib/helper/recurrence-expression-util';
	import { DateDisplayUtil } from "$lib/helper/date-display-util";
	import { goto } from '$app/navigation';
	import { readUrlParams, writeUrlParams, Serializers } from '$lib/helper/url-filters';
	import { parseDatetimeParam, datetimeToParam, passesDatetimeFilter, type DatetimeFilterValue } from '$lib/helper/datetime-filter-url';
	import { readSavedFilter, writeSavedFilter } from '$lib/helper/filter-persistence';
	import { JobMasterConfigUtil } from "$lib/api/job-master-config-util";

	type RecurringScheduleStatus = components["schemas"]["RecurringScheduleStatus"];
	type RecurringScheduleType = components["schemas"]["RecurringScheduleType"];

	type RecurringScheduleRow = {
		id: string;
		jobType: string;
		handler: string;
		description: string;
		expressionTypeId?: string;
		expression?: string;
		frequency: string;
		tz?: string;
		nextRun: string;
		nextScheduledAtRaw?: string;
		createdAtRaw?: string;
		metadata: Record<string, string>;
		scheduleStatus: RecurringScheduleStatusLabel;
		scheduleStatusAgo: string;
		status: RecurringScheduleStatus;
		scheduleType: RecurringScheduleType;
		lastJobStatus?: JobStatusLabel;
		profileId?: string;
		startBefore?: string;
		endBefore?: string;
		isStaticIdle?: boolean;
		workerLane?: string;
	};

	let rows: RecurringScheduleRow[] = [];
	let listView: ListView = ListViewPreference.initial("recurring-schedules");

	const DEFAULT_STATUSES = ["Active"];
	const DEFAULT_SORT_DIRECTION: "asc" | "desc" = "desc";

	const urlParamDefs = {
		page: { defaultValue: 0, ...Serializers.number },
		size: { defaultValue: 10, ...Serializers.number },
		sortDirection: { defaultValue: "" as "" | "asc" | "desc" },
		statuses: { defaultValue: [] as string[], ...Serializers.stringArray },
		createdAt: { defaultValue: "" as string }
	};

	let _initParams = readUrlParams(urlParamDefs);

	let filterKeySeed = 0;
	let filterKeyBase = $page.url.search;
	let filterKey = `${filterKeyBase}|${filterKeySeed}`;
	let lastSearch = $page.url.search;
	$: if ($page.url.search !== lastSearch) {
		lastSearch = $page.url.search;
		filterKeyBase = $page.url.search;
		filterKey = `${filterKeyBase}|${filterKeySeed}`;
		_initParams = readUrlParams(urlParamDefs);
		pageSize = _initParams.size;
		pageIndex = _initParams.page;
		sortDirection = _initParams.sortDirection || "";
		selectedStatuses = [..._initParams.statuses];
		filterValues = parseDatetimeParam(_initParams.createdAt, "createdAt");
		refreshNow();
	}

	let refreshIntervalSec = 20;
	let lastUpdatedAt = new Date();
	let isRefreshing = false;
	let poller: number | undefined;
	let activeFiltersCount = 0;

	const clusterId = () => $page.params.cluster;

	// Load saved filters from localStorage
	function loadSavedFilters() {
		const saved = readSavedFilter(`recurring-schedules-filters-${clusterId()}`, "");
		if (!saved) return null;
		try {
			return JSON.parse(saved);
		} catch {
			return null;
		}
	}

	// Initialize with URL values if present
	let selectedStatuses: string[] = _initParams.statuses.length > 0 ? [..._initParams.statuses] : [];
	let sortDirection: "" | "asc" | "desc" = _initParams.sortDirection || "";

	type FilterValues = Record<string, unknown>;
	let filterValues: FilterValues = _initParams.createdAt ? parseDatetimeParam(_initParams.createdAt, "createdAt") : {};

	$: createdAtFilter = (filterValues.createdAt ?? {}) as DatetimeFilterValue;

	$: filtered = rows.filter((r) => {
		if (selectedStatuses.length > 0 && !selectedStatuses.includes(r.scheduleStatus)) return false;
		if (!passesDatetimeFilter(createdAtFilter, r.createdAtRaw)) return false;
		return true;
	});

	let pageIndex = _initParams.page;
	let pageSize = _initParams.size;

	function syncToUrl() {
		writeUrlParams(urlParamDefs, {
			page: pageIndex,
			size: pageSize,
			sortDirection,
			statuses: selectedStatuses,
			createdAt: datetimeToParam(filterValues, "createdAt")
		});
	}

	$: filterValues, selectedStatuses, sortDirection, pageIndex, pageSize, syncToUrl();

	function resetFilters() {
		selectedStatuses = [];
		filterValues = {};
		sortDirection = "";
		pageIndex = 0;
		filterKeySeed += 1;
		filterKey = `${filterKeyBase}|${filterKeySeed}`;
		syncToUrl();
		refreshNow();
	}

	$: totalCount = filtered.length;

	$: {
		const maxPageIndex = Math.max(0, Math.ceil(totalCount / pageSize) - 1);
		if (pageIndex > maxPageIndex) pageIndex = maxPageIndex;
		if (pageIndex < 0) pageIndex = 0;
	}

	$: sorted = filtered.slice().sort((a, b) => {
		const effectiveDir: "asc" | "desc" = sortDirection === "asc" || sortDirection === "desc" ? sortDirection : DEFAULT_SORT_DIRECTION;
		const dir = effectiveDir === "asc" ? 1 : -1;
		const safeTime = (iso: string | undefined) => {
			if (!iso) return Number.MIN_SAFE_INTEGER;
			const t = new Date(iso).getTime();
			return Number.isFinite(t) ? t : Number.MIN_SAFE_INTEGER;
		};
		return (safeTime(a.createdAtRaw) - safeTime(b.createdAtRaw)) * dir;
	});

	$: paged = sorted.slice(pageIndex * pageSize, pageIndex * pageSize + pageSize);
	$: {
		const statusesActive = selectedStatuses.length > 0 ? 1 : 0;
		const createdActive = filterValues?.createdAt ? 1 : 0;
		const sortActive = sortDirection ? 1 : 0;
		activeFiltersCount = statusesActive + createdActive + sortActive;
	}

	function stringifyMetadata(meta: Record<string, unknown> | null | undefined): Record<string, string> {
		if (!meta) return {};
		const out: Record<string, string> = {};
		for (const [k, v] of Object.entries(meta)) {
			if (v === null || v === undefined) continue;
			if (typeof v === "string") out[k] = v;
			else if (typeof v === "number" || typeof v === "boolean") out[k] = String(v);
			else {
				try {
					out[k] = JSON.stringify(v);
				} catch {
					out[k] = String(v);
				}
			}
		}
		return out;
	}

	function metadataPairs(r: RecurringScheduleRow): Array<[string, string]> {
		return Object.entries(r.metadata).filter(([k]) => k.startsWith("!"));
	}

	function scheduleBadgeClass(r: RecurringScheduleRow): string {
		return RecurringSchedulesStatusUtil.getBadgeClassByStatus(r.status);
	}

	function lastJobBadgeClass(status: JobStatusLabel): string {
		return JobStatusUtil.getBadgeClass(status);
	}

	function mapScheduleStatus(status?: number | string): RecurringScheduleStatusLabel {
		if (status == null) return RecurringSchedulesStatusUtil.Label.Inactive;
		try {
			return RecurringSchedulesStatusUtil.getLabel(status);
		} catch {
			return RecurringSchedulesStatusUtil.Label.Inactive;
		}
	}

	function mapLastJobStatus(status?: number): JobStatusLabel | undefined {
		if (!status) return undefined;
		try {
			return JobStatusUtil.getLabel(status);
		} catch {
			return undefined;
		}
	}

	function formatCronExpression(cron?: string): string {
		if (!cron) return "Unknown";
		return cron;
	}

	function formatNextRun(nextRun?: string): string {
		if (!nextRun) return "—";
		return DateDisplayUtil.formatRelativeOrDate(nextRun);
	}

	function formatTimeAgo(timestamp?: string): string {
		if (!timestamp) return "Never";
		return DateDisplayUtil.formatRelativeOrDate(timestamp);
	}

	function navigateToDetail(scheduleId: string) {
		goto(JobMasterConfigUtil.resolveHref(`/recurring-schedules/${scheduleId}`, clusterId()));
	}

	async function refreshNow() {
		isRefreshing = true;
		try {
			const cid = clusterId();
			if (!cid) return;

			const jm = await ApiClientUtil.CreateApiClientFromConfig(fetch);

			const response = await (jm as any).GET("/{clusterId}/recurring-schedules", {
				params: {
					path: { clusterId: cid },
					query: {
						CountLimit: 1000
					}
				}
			});

			if (response.error) {
				console.error("API error:", response.error);
				return;
			}

			const apiSchedules = (response.data as any) || [];

			rows = apiSchedules.map((schedule: any) => {
				const expressionTypeId =
					schedule.expressionTypeId ??
					schedule.expressionType ??
					schedule.recurrenceExpressionTypeId ??
					schedule.recurrenceTypeId ??
					undefined;

				const expression =
					schedule.cronExpression ??
					schedule.expression ??
					schedule.recurrenceExpression ??
					schedule.scheduleExpression ??
					undefined;

				const meta = stringifyMetadata(schedule.metadata);

				return {
					id: schedule.id ?? "",
					jobType: schedule.jobDefinitionId ?? "Unknown",
					handler: schedule.profileId ?? "Handler",
					description: meta["description"] ?? schedule.description ?? "",
					metadata: meta,
					expressionTypeId: expressionTypeId,
					expression: expression,
					frequency: RecurrenceExpressionUtil.formatExpression(expressionTypeId, expression) ?? formatCronExpression(schedule.cronExpression),
					tz: schedule.timeZoneId,
					nextRun: formatNextRun(schedule.nextScheduledAt),
					nextScheduledAtRaw: schedule.nextScheduledAt ?? undefined,
					createdAtRaw: schedule.createdAt ?? undefined,
					scheduleStatus: mapScheduleStatus(schedule.status),
					scheduleStatusAgo: formatTimeAgo(schedule.lastJobExecutedAt),
					status: schedule.status ?? 3,
					scheduleType: schedule.scheduleType ?? 2,
					lastJobStatus: mapLastJobStatus(schedule.lastJobStatus),
					profileId: schedule.profileId ?? undefined,
					startBefore: schedule.startBefore ?? undefined,
					endBefore: schedule.endBefore ?? undefined,
					isStaticIdle: schedule.isStaticIdle ?? false,
					workerLane: schedule.workerLane ?? undefined
				};
			});

			lastUpdatedAt = new Date();
		} catch (e) {
			console.error("Refresh failed", e);
		} finally {
			isRefreshing = false;
		}
	}

	function restartPoller() {
		if (poller) window.clearInterval(poller);
		poller = window.setInterval(() => {
			refreshNow();
		}, refreshIntervalSec * 1000);
	}




	onMount(() => {
		const rawSearch = window.location.search;
		const hasUserUrlParams = rawSearch.length > 0 && rawSearch !== "?" && new URLSearchParams(rawSearch).toString().length > 0;

		if (!hasUserUrlParams) {
			const savedFilters = loadSavedFilters();
			if (savedFilters) {
				selectedStatuses = savedFilters.statuses !== undefined ? savedFilters.statuses : [...DEFAULT_STATUSES];
				sortDirection = savedFilters.sortDirection !== undefined ? savedFilters.sortDirection : DEFAULT_SORT_DIRECTION;
				pageSize = savedFilters.pageSize !== undefined ? savedFilters.pageSize : 10;
				filterValues = savedFilters.createdAt ? parseDatetimeParam(savedFilters.createdAt, "createdAt") : {};
			} else {
				selectedStatuses = [...DEFAULT_STATUSES];
				sortDirection = DEFAULT_SORT_DIRECTION;
			}
			syncToUrl();
		}

		refreshNow();
		restartPoller();
	});

	onDestroy(() => {
		if (poller) window.clearInterval(poller);

		// Save current filters to localStorage on unmount
		writeSavedFilter(
			`recurring-schedules-filters-${clusterId()}`,
			JSON.stringify({
				statuses: selectedStatuses,
				sortDirection,
				pageSize,
				createdAt: datetimeToParam(filterValues, "createdAt")
			})
		);
	});
</script>

<div class="bg-base-100">
	<div class="mx-auto max-w-full px-6 py-6">
				<h1 class="text-2xl font-semibold tracking-tight">Recurring Schedules</h1>

		<div class="mt-6 flex flex-wrap items-center justify-between gap-4">
			{#key filterKey}
			<div class="flex flex-wrap items-center gap-2">
				<FilterDropdownMulti
					label="Status"
					options={[
						{ value: "Active", label: "Active" },
						{ value: "Inactive", label: "Inactive" },
						{ value: "Completed", label: "Completed" },
						{ value: "Failed", label: "Failed" }
					]}
					bind:values={selectedStatuses}
					on:change={() => { pageIndex = 0; }}
				/>

				<FilterContainer
					initialValues={filterValues}
					onChange={(v) => {
						filterValues = v;
						pageIndex = 0;
					}}
				>
					<FilterItem
						id="createdAt"
						label="Created At"
						type="datetime"
						presets={[
							{ type: "LAST_MINUTES", minutes: 60, label: "Last 1 hour" },
							{ type: "LAST_MINUTES", minutes: 1440, label: "Last 24 hours" }
						]}
					/>
				</FilterContainer>

				{#if activeFiltersCount > 0}
				<button
					type="button"
					class="btn btn-sm bg-red-200 text-red-900 border border-red-300 hover:bg-red-300"
					on:click={resetFilters}
				>
					Clear filters
				</button>
				{/if}
			</div>
			{/key}

			<div class="flex flex-wrap items-center gap-2">
				<FilterDropdown
					label="Sort By"
					options={[
						{ value: "desc", label: "Recents" },
						{ value: "asc", label: "Olders" }
					]}
					value={sortDirection}
					on:change={(e) => {
						sortDirection = (e.detail as "" | "asc" | "desc") ?? "";
						pageIndex = 0;
					}}
				/>
				<Pager
					bind:pageIndex
					bind:pageSize
					totalCount={filtered.length}
					currentCount={paged.length}
					disabled={isRefreshing}
					showPageSize={true}
				/>
				<button class="btn btn-xs" on:click={refreshNow} disabled={isRefreshing}>Refresh</button>
				<ViewToggle pageKey="recurring-schedules" bind:view={listView} />
			</div>
		</div>
		{#if listView === "cards"}
		<div class="mt-4 grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-4">
			{#each paged as r (r.id)}
				<a href={JobMasterConfigUtil.resolveHref(`/recurring-schedules/${r.id}`, clusterId())} class="card card-sm min-w-0 bg-base-200/60 border border-base-300/60 shadow hover:border-primary/40 transition-colors">
					<div class="card-body gap-3">
						<div class="flex items-start justify-between gap-2">
							<span class="font-medium truncate">{r.jobType}</span>
							{#if r.isStaticIdle}
								<span class="badge badge-sm badge-ghost whitespace-nowrap">Idle</span>
							{:else}
								<span class={"badge badge-sm whitespace-nowrap " + scheduleBadgeClass(r)}>{r.scheduleStatus}</span>
							{/if}
						</div>
						<span class="font-mono text-xs opacity-60 truncate" title={r.id}>{r.id}</span>
						<dl class="grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-sm">
							<dt class="opacity-60">Expression</dt>
							<dd class="text-right font-mono truncate" title={r.expression ?? undefined}>{r.expression ? r.frequency : "—"}</dd>
							{#if r.lastJobStatus}
								<dt class="opacity-60">Last Job</dt>
								<dd class="text-right">
									<span class={"badge badge-sm whitespace-nowrap " + lastJobBadgeClass(r.lastJobStatus)}>{r.lastJobStatus}</span>
									<span class="text-xs opacity-60">{r.scheduleStatusAgo}</span>
								</dd>
							{/if}
							<dt class="opacity-60">Worker Lane</dt>
							<dd class="text-right truncate">{r.workerLane || "—"}</dd>
							<dt class="opacity-60">Start After</dt>
							<dd class="text-right">{r.startBefore ? DateDisplayUtil.formatDateTime(r.startBefore) : "—"}</dd>
							<dt class="opacity-60">End Before</dt>
							<dd class="text-right">{r.endBefore ? DateDisplayUtil.formatDateTime(r.endBefore) : "—"}</dd>
						</dl>
						{#if metadataPairs(r).length > 0}
							<div class="flex flex-wrap gap-1">
								{#each metadataPairs(r) as [k, v] (k)}
									<span class="badge badge-ghost badge-sm">{k}={v}</span>
								{/each}
							</div>
						{/if}
					</div>
				</a>
			{/each}
		</div>
		{#if filtered.length === 0}
			<div class="mt-4 py-10 text-center opacity-60">No schedules found.</div>
		{/if}
		{:else}
		<div class="mt-4 card bg-base-200/60 border border-base-300/60 shadow-lg">
			<div class="overflow-x-auto">
				<table class="table">
					<thead>
					<tr class="text-base-content/70">
						<th>Id</th>
						<th>Job Definition Id</th>
						<th>Expression</th>
						<th>Status</th>
						<th>Worker Lane</th>
						<th>Metadata</th>
						<th>Start After</th>
						<th>End Before</th>
					</tr>
					</thead>

					<tbody>
					{#each paged as r (r.id)}
						<tr class="hover cursor-pointer" on:click={() => navigateToDetail(r.id)}>
							<td>
								<span class="font-mono text-sm opacity-80">{r.id}</span>
							</td>

							<td>
								<span class="font-medium">{r.jobType}</span>
							</td>

							<td>
								<div class="font-mono text-sm opacity-90">
									{#if r.expression}
										<span class="tooltip" data-tip={r.expression}>
											{r.frequency}
										</span>
									{:else}
										<span class="opacity-60">—</span>
									{/if}
								</div>
							</td>

							<td>
								<div class="flex flex-col gap-1">
									<div class="flex items-center gap-2">
										{#if r.isStaticIdle}
											<span class="badge badge-sm badge-ghost whitespace-nowrap">Idle</span>
										{:else}
											<span class={"badge badge-sm whitespace-nowrap " + scheduleBadgeClass(r)}>{r.scheduleStatus}</span>
										{/if}
									</div>
									{#if r.lastJobStatus}
										<div class="flex items-center gap-1">
											<span class={"badge badge-sm whitespace-nowrap " + lastJobBadgeClass(r.lastJobStatus)}>{r.lastJobStatus}</span>
											<span class="text-xs opacity-60">{r.scheduleStatusAgo}</span>
										</div>
									{/if}
								</div>
							</td>

							<td>
								{#if r.workerLane}
									<span class="font-medium opacity-90">{r.workerLane}</span>
								{:else}
									<span class="opacity-60">—</span>
								{/if}
							</td>

							<td>
								{#if metadataPairs(r).length === 0}
									<span class="opacity-60">—</span>
								{:else}
									<div class="flex flex-wrap gap-1">
										{#each metadataPairs(r) as [k, v] (k)}
											<span class="badge badge-ghost badge-sm">{k}={v}</span>
										{/each}
									</div>
								{/if}
							</td>

							<td>
								{#if r.startBefore}
									<span class="text-sm whitespace-nowrap">{DateDisplayUtil.formatDateTime(r.startBefore)}</span>
								{:else}
									<span class="opacity-60">—</span>
								{/if}
							</td>

							<td>
								{#if r.endBefore}
									<span class="text-sm whitespace-nowrap">{DateDisplayUtil.formatDateTime(r.endBefore)}</span>
								{:else}
									<span class="opacity-60">—</span>
								{/if}
							</td>
						</tr>
					{/each}

					{#if filtered.length === 0}
						<tr>
							<td colspan="8">
								<div class="py-8 text-center opacity-70">No schedules found.</div>
							</td>
						</tr>
					{/if}
					</tbody>
				</table>
			</div>
		</div>
		{/if}
	</div>

</div>
