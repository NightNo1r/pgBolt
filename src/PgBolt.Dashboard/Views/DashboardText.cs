namespace PgBolt.Dashboard.Views;

/// <summary>Zero-allocation localization strings for English (default) and Russian dashboard UI.</summary>
internal static class DashboardText
{
    private static bool IsEn(DashboardLanguage lang) => lang == DashboardLanguage.English;

    // Navigation & titles
    public static string NavOverview(DashboardLanguage l) => IsEn(l) ? "Overview" : "Обзор";
    public static string NavQueues(DashboardLanguage l) => IsEn(l) ? "Queues" : "Очереди";
    public static string NavJobs(DashboardLanguage l) => IsEn(l) ? "Jobs" : "Задачи";
    public static string NavBatches(DashboardLanguage l) => IsEn(l) ? "Batches" : "Пакеты";
    public static string NavRecurring(DashboardLanguage l) => IsEn(l) ? "Recurring" : "Расписания";
    public static string NavServers(DashboardLanguage l) => IsEn(l) ? "Servers" : "Серверы";
    public static string NavTypes(DashboardLanguage l) => IsEn(l) ? "Job types" : "Типы задач";
    public static string NavAudit(DashboardLanguage l) => IsEn(l) ? "Audit" : "Аудит";
    public static string TitleJob(DashboardLanguage l) => IsEn(l) ? "Job" : "Задача";
    public static string TitleBatch(DashboardLanguage l) => IsEn(l) ? "Batch" : "Пакет";
    public static string TitleRecurring(DashboardLanguage l) => IsEn(l) ? "Recurring job" : "Расписание";
    public static string TitleEnqueue(DashboardLanguage l, string name) => IsEn(l) ? $"Enqueue {name}" : $"Поставить {name}";
    public static string TitleError(DashboardLanguage l) => IsEn(l) ? "Error" : "Ошибка";

    // Common labels
    public static string Loading(DashboardLanguage l) => IsEn(l) ? "Loading…" : "загрузка…";
    public static string NoData(DashboardLanguage l) => IsEn(l) ? "No data" : "нет данных";
    public static string None(DashboardLanguage l) => IsEn(l) ? "None" : "нет";
    public static string More(DashboardLanguage l) => IsEn(l) ? "More" : "ещё";
    public static string Yes(DashboardLanguage l) => IsEn(l) ? "yes" : "да";
    public static string No(DashboardLanguage l) => IsEn(l) ? "no" : "нет";
    public static string All(DashboardLanguage l) => IsEn(l) ? "All" : "все";
    public static string Apply(DashboardLanguage l) => IsEn(l) ? "Apply" : "Применить";
    public static string Refresh(DashboardLanguage l) => IsEn(l) ? "Refresh" : "обновить";
    public static string Select(DashboardLanguage l) => IsEn(l) ? "Select" : "выбрать";
    public static string SelectAll(DashboardLanguage l) => IsEn(l) ? "Select all" : "выбрать все";
    public static string SearchPlaceholder(DashboardLanguage l) => IsEn(l) ? "search (id, key, error)" : "поиск (id, ключ, ошибка)";
    public static string FilterByNamePlaceholder(DashboardLanguage l) => IsEn(l) ? "filter by name" : "фильтр по имени";
    public static string FromPlaceholder(DashboardLanguage l) => IsEn(l) ? "from (UTC ISO)" : "от (UTC ISO)";
    public static string ToPlaceholder(DashboardLanguage l) => IsEn(l) ? "to (UTC ISO)" : "до (UTC ISO)";
    public static string Redacted(DashboardLanguage l) => IsEn(l) ? "[hidden]" : "[скрыто]";
    public static string JobLink(DashboardLanguage l) => IsEn(l) ? "job" : "задача";
    public static string NextPage(DashboardLanguage l) => IsEn(l) ? "Next page" : "следующая страница";
    public static string ScannedTo(DashboardLanguage l) => IsEn(l) ? "Scanned through " : "Просмотрено до ";
    public static string ContinueSearch(DashboardLanguage l) => IsEn(l) ? "Continue search" : "продолжить поиск";

    // Overview
    public static string LiveServers(DashboardLanguage l) => IsEn(l) ? "Live servers" : "Живые серверы";
    public static string LastHour(DashboardLanguage l) => IsEn(l) ? "Last hour" : "Последний час";
    public static string Last24Hours(DashboardLanguage l) => IsEn(l) ? "Last 24 hours" : "Последние 24 часа";
    public static string ApproximateStatsNote(DashboardLanguage l) => IsEn(l)
        ? "Statistics are approximate. They count outcomes acknowledged by workers. Jobs that failed when their lease expired appear in the Failed list only."
        : "статистика приблизительная: учитываются исходы, подтверждённые воркерами; терминальные Failed по истёкшему lease в ней не видны (они есть в списке Failed)";
    public static string StatsNotRunningPrefix(DashboardLanguage l) => IsEn(l)
        ? "The snapshot is stale. No process is running maintenance ("
        : "снимок не обновляется: ни один процесс не выполняет обслуживание (";
    public static string StatsFailing(DashboardLanguage l) => IsEn(l)
        ? "Last statistics snapshot failed:"
        : "последний проход снимка статистики завершился ошибкой:";

    // Queues
    public static string Queue(DashboardLanguage l) => IsEn(l) ? "Queue" : "Очередь";
    public static string QueuesHeader(DashboardLanguage l) => IsEn(l) ? "Queues" : "Очереди";
    public static string ServersHeader(DashboardLanguage l) => IsEn(l) ? "Servers" : "Серверы";
    public static string Snapshot(DashboardLanguage l) => IsEn(l) ? "Snapshot" : "Снимок";
    public static string Limit(DashboardLanguage l) => IsEn(l) ? "Limit" : "Лимит";
    public static string Weight(DashboardLanguage l) => IsEn(l) ? "Weight" : "Вес";
    public static string LagHeader(DashboardLanguage l) => IsEn(l) ? "Lag" : "Задержка";
    public static string LimitLower(DashboardLanguage l) => IsEn(l) ? "limit" : "лимит";
    public static string WeightLower(DashboardLanguage l) => IsEn(l) ? "weight" : "вес";
    public static string SetLimit(DashboardLanguage l) => IsEn(l) ? "Set limit" : "Задать лимит";
    public static string SetWeight(DashboardLanguage l) => IsEn(l) ? "Set weight" : "Задать вес";
    public static string Unlimited(DashboardLanguage l) => IsEn(l) ? "Unlimited" : "Без лимита";
    public static string NoWeight(DashboardLanguage l) => IsEn(l) ? "Unweighted" : "Без веса";
    public static string PauseTitle(DashboardLanguage l) => IsEn(l) ? "Paused" : "Пауза";
    public static string PauseButton(DashboardLanguage l) => IsEn(l) ? "Pause" : "Пауза";
    public static string ResumeQueueButton(DashboardLanguage l) => IsEn(l) ? "Resume" : "Возобновить";
    public static string RateLimitHeader(DashboardLanguage l) => IsEn(l) ? "Rate limit" : "Лимит/с";
    public static string RateLimitLower(DashboardLanguage l) => IsEn(l) ? "jobs/s" : "задач/с";
    public static string SetRateLimit(DashboardLanguage l) => IsEn(l) ? "Set rate" : "Задать";
    public static string ClearRateLimit(DashboardLanguage l) => IsEn(l) ? "Clear rate" : "Снять";
    public static string ResetToCode(DashboardLanguage l) => IsEn(l) ? "Restore configured default" : "Сбросить к значению из кода";
    public static string ResetSettingsCache(DashboardLanguage l) => IsEn(l) ? "Reset settings cache" : "Сбросить кэш настроек";
    public static string OtherPodsCacheNote(DashboardLanguage l) => IsEn(l)
        ? "Other pods pick up changes according to QueueSettingsRefreshInterval and their cache TTL"
        : "другие поды подхватят изменения в пределах QueueSettingsRefreshInterval и TTL их кэша";
    public static string NoQueues(DashboardLanguage l) => IsEn(l) ? "No queues" : "очередей нет";
    public static string OverriddenPrefix(DashboardLanguage l) => IsEn(l) ? "overridden by " : "переопределён: ";
    public static string FromCode(DashboardLanguage l) => IsEn(l) ? "configured default" : "из кода";
    public static string ConfirmQueuePause(DashboardLanguage l, string queue) => IsEn(l)
        ? $"Pause queue '{queue}'?"
        : $"Поставить очередь «{queue}» на паузу?";
    public static string ConfirmQueueResume(DashboardLanguage l, string queue) => IsEn(l)
        ? $"Resume queue '{queue}'?"
        : $"Возобновить очередь «{queue}»?";
    public static string ConfirmQueueUnlimited(DashboardLanguage l, string queue) => IsEn(l)
        ? $"Remove concurrency limit for queue '{queue}'?"
        : $"Снять лимит параллелизма для очереди «{queue}»?";

    // Jobs & JobCard
    public static string TransitionsPrefix(DashboardLanguage l) => IsEn(l) ? "Transitions over " : "переходы за ";
    public static string DaysSuffix(DashboardLanguage l) => IsEn(l) ? " days" : " сут";
    public static string FullRetention(DashboardLanguage l) => IsEn(l) ? "the retention period" : "всё время хранения";
    public static string ChooseQueue(DashboardLanguage l) => IsEn(l) ? "Select a queue:" : "Выберите очередь:";
    public static string QueueLower(DashboardLanguage l) => IsEn(l) ? "queue" : "очередь";
    public static string TypeLower(DashboardLanguage l) => IsEn(l) ? "type" : "тип";
    public static string NoJobs(DashboardLanguage l) => IsEn(l) ? "No jobs" : "задач нет";
    public static string CancelSelected(DashboardLanguage l) => IsEn(l) ? "Cancel selected" : "отменить выбранные";
    public static string TriggerSelected(DashboardLanguage l) => IsEn(l) ? "Trigger selected" : "запустить выбранные";
    public static string RequeueSelected(DashboardLanguage l) => IsEn(l) ? "Requeue selected" : "перезапустить выбранные";
    public static string CancelMatching(DashboardLanguage l) => IsEn(l) ? "Cancel matching (max 500)" : "отменить по фильтру (до 500)";
    public static string RequeueMatching(DashboardLanguage l) => IsEn(l) ? "Requeue matching (max 500)" : "перезапустить по фильтру (до 500)";
    public static string ConfirmBulkCancel(DashboardLanguage l) => IsEn(l)
        ? "Cancel selected jobs?"
        : "Отменить выбранные задачи?";
    public static string ConfirmFilterBulkCancel(DashboardLanguage l) => IsEn(l)
        ? "Cancel up to 500 jobs matching the current filter?"
        : "Отменить до 500 задач, подходящих под текущий фильтр?";
    public static string ConfirmFilterBulkRequeue(DashboardLanguage l) => IsEn(l)
        ? "Requeue up to 500 jobs matching the current filter?"
        : "Перезапустить до 500 задач, подходящих под текущий фильтр?";
    public static string TypeHeader(DashboardLanguage l) => IsEn(l) ? "Type" : "Тип";
    public static string PriorityHeader(DashboardLanguage l) => IsEn(l) ? "Priority" : "Приоритет";
    public static string AttemptHeader(DashboardLanguage l) => IsEn(l) ? "Attempt" : "Попытка";
    public static string CreatedHeader(DashboardLanguage l) => IsEn(l) ? "Created" : "Создана";
    public static string RunAtHeader(DashboardLanguage l) => IsEn(l) ? "Run at" : "Запуск";
    public static string StartedHeader(DashboardLanguage l) => IsEn(l) ? "Started" : "Начата";
    public static string ServerHeader(DashboardLanguage l) => IsEn(l) ? "Server" : "Сервер";
    public static string FinishedHeader(DashboardLanguage l) => IsEn(l) ? "Finished" : "Завершена";
    public static string EventHeader(DashboardLanguage l) => IsEn(l) ? "Event" : "Событие";
    public static string MessageHeader(DashboardLanguage l) => IsEn(l) ? "Message" : "Сообщение";
    public static string ActionsHeader(DashboardLanguage l) => IsEn(l) ? "Actions" : "Действия";
    public static string ExceptionHeader(DashboardLanguage l) => IsEn(l) ? "Exception" : "Исключение";
    public static string TimeHeader(DashboardLanguage l) => IsEn(l) ? "Time" : "Время";
    public static string CancelRequested(DashboardLanguage l) => IsEn(l) ? "cancellation requested" : "отмена запрошена";
    public static string CancelLabel(DashboardLanguage l) => IsEn(l) ? "Cancellation" : "Отмена";
    public static string RequestedLabel(DashboardLanguage l) => IsEn(l) ? "requested" : "запрошена";
    public static string LeaseExpiredMessage(DashboardLanguage l) => IsEn(l)
        ? "Lease expired on the final attempt"
        : "lease истёк на последней попытке";
    public static string ScheduleLabel(DashboardLanguage l) => IsEn(l) ? "Schedule" : "Расписание";
    public static string ParentLabel(DashboardLanguage l) => IsEn(l) ? "Parent" : "Родитель";
    public static string ConditionLabel(DashboardLanguage l) => IsEn(l) ? "Condition" : "Условие";
    public static string UniqueKeyLabel(DashboardLanguage l) => IsEn(l) ? "Unique key" : "Уникальный ключ";
    public static string HeadersLabel(DashboardLanguage l) => IsEn(l) ? "Headers" : "Заголовки";
    public static string CancelReasonLabel(DashboardLanguage l) => IsEn(l) ? "Cancel reason" : "Причина отмены";
    public static string CancelReasonPlaceholder(DashboardLanguage l) => IsEn(l) ? "reason (optional)" : "причина (необязательно)";
    public static string? ContinuationLabel(DashboardLanguage l, short? code) => code switch
    {
        1 or 3 => IsEn(l) ? "OnSuccess" : "При успехе",
        2 or 4 => IsEn(l) ? "OnAnyFinished" : "При любом завершении",
        6 or 8 => IsEn(l) ? "OnFailed" : "При ошибке",
        7 or 9 => IsEn(l) ? "OnCancelled" : "При отмене",
        _ => null,
    };
    public static string ArgumentsHeader(DashboardLanguage l) => IsEn(l) ? "Arguments" : "Аргументы";
    public static string EventsHeader(DashboardLanguage l) => IsEn(l) ? "Events" : "События";
    public static string NoEvents(DashboardLanguage l) => IsEn(l) ? "No events" : "событий нет";
    public static string ContinuationsHeader(DashboardLanguage l) => IsEn(l) ? "Continuations" : "Продолжения";
    public static string BatchContinuationsHeader(DashboardLanguage l) => IsEn(l) ? "Batch continuations" : "Batch-продолжения";
    public static string ActionTrigger(DashboardLanguage l) => IsEn(l) ? "Trigger" : "запустить";
    public static string ActionCancel(DashboardLanguage l) => IsEn(l) ? "Cancel" : "отменить";
    public static string ActionRequeue(DashboardLanguage l) => IsEn(l) ? "Requeue" : "перезапустить";
    public static string ActionPause(DashboardLanguage l) => IsEn(l) ? "Pause" : "пауза";
    public static string ActionResume(DashboardLanguage l) => IsEn(l) ? "Resume" : "возобновить";
    public static string ActionDelete(DashboardLanguage l) => IsEn(l) ? "Delete" : "удалить";
    public static string ActionReschedule(DashboardLanguage l) => IsEn(l) ? "Reschedule" : "перенести";
    public static string ActionPurgeFailed(DashboardLanguage l) => IsEn(l) ? "Purge failed (max 500)" : "очистить Failed (до 500)";
    public static string ReschedulePlaceholder(DashboardLanguage l) => IsEn(l) ? "UTC ISO or seconds" : "UTC ISO или сек.";
    public static string ConfirmJobDelete(DashboardLanguage l) => IsEn(l)
        ? "Permanently delete this job?"
        : "Удалить эту задачу безвозвратно?";
    public static string ConfirmPurgeFailed(DashboardLanguage l) => IsEn(l)
        ? "Permanently delete up to 500 failed jobs matching the current filter?"
        : "Безвозвратно удалить до 500 задач Failed, подходящих под текущий фильтр?";
    public static string JobDeletedText(DashboardLanguage l, Guid id) => IsEn(l)
        ? $"Job {id} deleted."
        : $"Задача {id} удалена.";
    public static string BatchBuilding(DashboardLanguage l) => IsEn(l) ? "Building" : "Сборка";
    public static string SummaryPrefix(DashboardLanguage l, int done, int na) => IsEn(l)
        ? $"Applied {done}, not applicable {na}"
        : $"выполнено {done}, неприменимо {na}";

    // Batches
    public static string StateHeader(DashboardLanguage l) => IsEn(l) ? "State" : "Состояние";
    public static string SucceededOfTotal(DashboardLanguage l) => IsEn(l) ? "Succeeded / total" : "Succeeded / всего";
    public static string CreatedMale(DashboardLanguage l) => IsEn(l) ? "Created" : "Создан";
    public static string FinishedMale(DashboardLanguage l) => IsEn(l) ? "Finished" : "Завершён";
    public static string NoBatches(DashboardLanguage l) => IsEn(l) ? "No batches" : "batches нет";
    public static string ProgressHeader(DashboardLanguage l) => IsEn(l) ? "Progress" : "Прогресс";
    public static string OuterBatch(DashboardLanguage l) => IsEn(l) ? "Outer batch" : "Внешний batch";
    public static string NestedBatches(DashboardLanguage l) => IsEn(l) ? "Nested batches" : "Вложенные batches";
    public static string ConfirmBatchCancel(DashboardLanguage l) => IsEn(l)
        ? "Cancel this batch and its pending jobs?"
        : "Отменить этот batch и его ожидающие задачи?";

    // Recurring
    public static string TimeZoneHeader(DashboardLanguage l) => IsEn(l) ? "Time zone" : "Часовой пояс";
    public static string OwnerHeader(DashboardLanguage l) => IsEn(l) ? "Owner" : "Владелец";
    public static string NextRunHeader(DashboardLanguage l) => IsEn(l) ? "Next run" : "Следующий запуск";
    public static string LastRunHeader(DashboardLanguage l) => IsEn(l) ? "Last run" : "Последний запуск";
    public static string ErrorHeader(DashboardLanguage l) => IsEn(l) ? "Error" : "Ошибка";
    public static string NoRecurring(DashboardLanguage l) => IsEn(l) ? "No schedules" : "расписаний нет";
    public static string PausedLower(DashboardLanguage l) => IsEn(l) ? "paused" : "пауза";
    public static string PauseLabel(DashboardLanguage l) => IsEn(l) ? "Paused" : "Пауза";
    public static string PausedAtLabel(DashboardLanguage l) => IsEn(l) ? "Paused at" : "Пауза с";
    public static string PausedByLabel(DashboardLanguage l) => IsEn(l) ? "Paused by" : "Пауза (кто)";
    public static string RunsHeader(DashboardLanguage l) => IsEn(l) ? "Runs" : "Запуски";
    public static string NoRuns(DashboardLanguage l) => IsEn(l) ? "No runs" : "запусков нет";
    public static string ScheduleRemoved(DashboardLanguage l) => IsEn(l) ? "schedule deleted" : "расписание удалено";
    public static string ConfirmRecurringDelete(DashboardLanguage l, string id) => IsEn(l)
        ? $"Delete schedule '{id}'?"
        : $"Удалить расписание «{id}»?";

    // Servers
    public static string NameHeader(DashboardLanguage l) => IsEn(l) ? "Name" : "Имя";
    public static string HostHeader(DashboardLanguage l) => IsEn(l) ? "Host" : "Хост";
    public static string CapacityHeader(DashboardLanguage l) => IsEn(l) ? "Capacity" : "Ёмкость";
    public static string StartedAtHeader(DashboardLanguage l) => IsEn(l) ? "Started" : "Старт";
    public static string SucceededHour(DashboardLanguage l) => IsEn(l) ? "Succeeded (last hour)" : "Succeeded за час";
    public static string FailedHour(DashboardLanguage l) => IsEn(l) ? "Failed (last hour)" : "Failed за час";
    public static string RetriedHour(DashboardLanguage l) => IsEn(l) ? "Retried (last hour)" : "Retried за час";
    public static string ServerNotResponding(DashboardLanguage l) => IsEn(l) ? "unresponsive" : "не отвечает";
    public static string NoServers(DashboardLanguage l) => IsEn(l) ? "No servers" : "серверов нет";
    public static string NoMaintenanceTasks(DashboardLanguage l) => IsEn(l) ? "No maintenance tasks" : "задач обслуживания нет";
    public static string MaintenanceTasksHeader(DashboardLanguage l) => IsEn(l) ? "Maintenance tasks" : "Задачи обслуживания";
    public static string TaskHeader(DashboardLanguage l) => IsEn(l) ? "Task" : "Задача";
    public static string RunningLower(DashboardLanguage l) => IsEn(l) ? "running" : "идёт";

    // Job types & Enqueue
    public static string AttemptsHeader(DashboardLanguage l) => IsEn(l) ? "Attempts" : "Попытки";
    public static string PublishedByHeader(DashboardLanguage l) => IsEn(l) ? "Published by" : "Опубликовал";
    public static string LastSeenHeader(DashboardLanguage l) => IsEn(l) ? "Last seen" : "Виден";
    public static string EnqueueAction(DashboardLanguage l) => IsEn(l) ? "Enqueue" : "Поставить";
    public static string NoJobTypes(DashboardLanguage l) => IsEn(l) ? "No job types" : "типов задач нет";
    public static string FormTab(DashboardLanguage l) => IsEn(l) ? "Form" : "Форма";
    public static string SchemaUnsupportedTitle(DashboardLanguage l) => IsEn(l)
        ? "The argument schema uses features outside the supported subset"
        : "схема args вне поддерживаемого подмножества";
    public static string OptionsLegend(DashboardLanguage l) => IsEn(l) ? "Options" : "Опции";
    public static string DelayLabel(DashboardLanguage l) => IsEn(l) ? "Delay (seconds)" : "Задержка, с";
    public static string RunAtLabel(DashboardLanguage l) => IsEn(l) ? "Run at" : "Время запуска";
    public static string MaxAttemptsLabel(DashboardLanguage l) => IsEn(l) ? "Max attempts" : "Попыток";
    public static string UniqueConflictLabel(DashboardLanguage l) => IsEn(l) ? "Unique conflict" : "Конфликт unique_key";
    public static string UniqueCooldownLabel(DashboardLanguage l) => IsEn(l) ? "Unique cooldown (seconds)" : "Cooldown unique_key, с";
    public static string HeadersOptionLabel(DashboardLanguage l) => IsEn(l) ? "Headers (JSON)" : "Заголовки (JSON)";
    public static string ActionsDisabled(DashboardLanguage l) => IsEn(l)
        ? "Actions are unavailable in read-only mode or without ActionsPolicy permission"
        : "действия недоступны: режим только для чтения или нет прав ActionsPolicy";
    public static string QueueSettingsDisabled(DashboardLanguage l) => IsEn(l)
        ? "Queue settings are unavailable in read-only mode or without QueueSettingsPolicy permission"
        : "настройки очередей недоступны: режим только для чтения или нет прав QueueSettingsPolicy";
    public static string EnqueueDisabled(DashboardLanguage l) => IsEn(l)
        ? "Actions are unavailable in read-only mode or without EnqueuePolicy permission"
        : "действия недоступны: режим только для чтения или нет прав EnqueuePolicy";

    // Errors & access
    public static string LocalOnlyError(DashboardLanguage l) => IsEn(l)
        ? "Local requests only. Configure authorization for the dashboard group."
        : "доступ только с локальных запросов: настройте авторизацию группы dashboard";
    public static string CsrfError(DashboardLanguage l) => IsEn(l)
        ? "request rejected by CSRF check"
        : "запрос отклонён проверкой CSRF";
    public static string DbUnavailable(DashboardLanguage l) => IsEn(l)
        ? "database unavailable"
        : "база данных недоступна";
    public static string QueryTimeoutError(DashboardLanguage l) => IsEn(l)
        ? "Query exceeded QueryTimeout. Narrow the filter."
        : "запрос не уложился в QueryTimeout, сузьте фильтр";
    public static string OverloadedError(DashboardLanguage l) => IsEn(l)
        ? "Dashboard is busy (MaxConcurrentQueries reached). Retry shortly."
        : "панель перегружена (достигнут лимит MaxConcurrentQueries), повторите позже";
    public static string RateLimitedError(DashboardLanguage l, int retryAfterSeconds) => IsEn(l)
        ? $"Too many mutating requests. Retry after {retryAfterSeconds}s."
        : $"слишком много изменяющих запросов, повторите через {retryAfterSeconds} с";
    public static string InternalError(DashboardLanguage l, Exception e) => IsEn(l)
        ? $"internal error: {e.GetType().Name}"
        : $"внутренняя ошибка: {e.GetType().Name}";

    // Action result notifications
    public static string NotifTriggered(DashboardLanguage l) => IsEn(l) ? "triggered" : "запущена";
    public static string NotifCancelled(DashboardLanguage l) => IsEn(l) ? "cancelled" : "отменена";
    public static string NotifCancelRequested(DashboardLanguage l) => IsEn(l) ? "cancellation requested" : "отмена запрошена";
    public static string NotifCancelAlreadyRequested(DashboardLanguage l) => IsEn(l) ? "cancellation already requested" : "отмена уже запрошена";
    public static string NotifAlreadyFinished(DashboardLanguage l) => IsEn(l) ? "job already finished" : "задача уже завершена";
    public static string NotifBatchAlreadyFinished(DashboardLanguage l) => IsEn(l) ? "batch already finished" : "batch уже завершён";
    public static string NotifNotScheduled(DashboardLanguage l) => IsEn(l) ? "not applicable: job is not Scheduled" : "неприменимо: задача не Scheduled";
    public static string NotifNotTerminal(DashboardLanguage l) => IsEn(l) ? "not applicable: job has not finished" : "неприменимо: задача не завершена";
    public static string NotifUniqueKeyConflict(DashboardLanguage l) => IsEn(l)
        ? "unique_key conflict: an active job with the same key exists"
        : "конфликт unique_key: есть активная задача с тем же ключом";
    public static string NotifRequeued(DashboardLanguage l) => IsEn(l) ? "requeued" : "поставлена заново";
    public static string NotifRescheduled(DashboardLanguage l) => IsEn(l) ? "rescheduled" : "перенесена";
    public static string NotifNotReschedulable(DashboardLanguage l) => IsEn(l) ? "not applicable: job cannot be rescheduled" : "неприменимо: задачу нельзя перенести";
    public static string NotifDeleted(DashboardLanguage l) => IsEn(l) ? "deleted" : "удалена";
    public static string NotifNotDeletable(DashboardLanguage l) => IsEn(l) ? "not applicable: job is not terminal" : "неприменимо: задача не завершена";
    public static string NotifPurged(DashboardLanguage l, int count) => IsEn(l) ? $"purged {count} failed jobs" : $"удалено задач Failed: {count}";
    public static string NotifRateLimitSet(DashboardLanguage l, double rate) => IsEn(l) ? $"rate limit {rate}/s" : $"лимит {rate}/с";
    public static string NotifRateLimitCleared(DashboardLanguage l) => IsEn(l) ? "rate limit cleared" : "лимит скорости снят";
    public static string NotifQueueResumed(DashboardLanguage l) => IsEn(l) ? "queue resumed" : "очередь возобновлена";
    public static string NotifJobNotFound(DashboardLanguage l) => IsEn(l) ? "job not found" : "задача не найдена";
    public static string NotifBatchNotFound(DashboardLanguage l) => IsEn(l) ? "batch not found" : "batch не найден";
    public static string NotifRecurringNotFound(DashboardLanguage l) => IsEn(l) ? "schedule not found" : "расписание не найдено";
    public static string NotifResumed(DashboardLanguage l) => IsEn(l) ? "resumed" : "возобновлено";
    public static string NotifPaused(DashboardLanguage l) => IsEn(l) ? "paused" : "пауза";
    public static string NotifCodeOwnedSchedule(DashboardLanguage l, string owner) => IsEn(l)
        ? $"schedule defined in code (owner {owner}), cannot delete"
        : $"расписание объявлено в коде (owner {owner}), удаление недоступно";
    public static string NotifTypeNotPublished(DashboardLanguage l, string name) => IsEn(l)
        ? $"job type {name} is not published"
        : $"тип задачи {name} не опубликован";
    public static string NotifLimitSet(DashboardLanguage l, int? value) => IsEn(l) ? $"limit {value}" : $"лимит {value}";
    public static string NotifUnlimited(DashboardLanguage l) => IsEn(l) ? "unlimited" : "без лимита";
    public static string NotifLimitFromCode(DashboardLanguage l) => IsEn(l) ? "configured limit" : "лимит из кода";
    public static string NotifWeightSet(DashboardLanguage l, int? value) => IsEn(l) ? $"weight {value}" : $"вес {value}";
    public static string NotifNoWeight(DashboardLanguage l) => IsEn(l) ? "unweighted" : "без веса";
    public static string NotifWeightFromCode(DashboardLanguage l) => IsEn(l) ? "configured weight" : "вес из кода";
    public static string NotifCacheReset(DashboardLanguage l) => IsEn(l) ? "settings cache reset" : "кэш настроек сброшен";
    public static string NotifJobEnqueued(DashboardLanguage l) => IsEn(l) ? "job enqueued" : "задача поставлена";
    public static string NotifActiveJobExists(DashboardLanguage l) => IsEn(l) ? "an active job already exists" : "уже есть активная задача";
    public static string NotifUniqueKeyJustFinished(DashboardLanguage l) => IsEn(l)
        ? "a job with this key just finished"
        : "задача с этим ключом только что завершилась";
    public static string NotifJobCreated(DashboardLanguage l, Guid? id) => IsEn(l) ? $"job {id} enqueued" : $"поставлена задача {id}";
    public static string NotifJobConflict(DashboardLanguage l, Guid id) => IsEn(l)
        ? $"not enqueued: active job {id} exists"
        : $"не поставлена: есть активная задача {id}";
    public static string NotifJobNotCreated(DashboardLanguage l) => IsEn(l) ? "not enqueued" : "не поставлена";
    public static string PayloadTooLarge(DashboardLanguage l, int maxBytes) => IsEn(l)
        ? $"payload exceeds maximum allowed size of {maxBytes} bytes"
        : $"размер данных превышает допустимый лимит {maxBytes} байт";
    public static string InvalidJson(DashboardLanguage l) => IsEn(l) ? "invalid JSON" : "некорректный JSON";
    public static string OptPriorityRange(DashboardLanguage l) => IsEn(l)
        ? "expected an integer between -32768 and 32767"
        : "ожидается целое число от -32768 до 32767";
    public static string OptDelayRange(DashboardLanguage l) => IsEn(l)
        ? "expected an integer number of seconds ≥ 0"
        : "ожидается целое число секунд ≥ 0";
    public static string OptMaxAttemptsRange(DashboardLanguage l) => IsEn(l)
        ? "expected an integer ≥ 1"
        : "ожидается целое число ≥ 1";
    public static string OptRunAtFormat(DashboardLanguage l) => IsEn(l)
        ? "expected ISO 8601 date-time"
        : "ожидается дата-время ISO 8601";
    public static string OptDelayAndRunAtExclusive(DashboardLanguage l) => IsEn(l)
        ? "delay and runAt are mutually exclusive"
        : "задержка и время запуска взаимоисключимы";
    public static string OptUniqueCooldownRange(DashboardLanguage l) => IsEn(l)
        ? "expected an integer number of seconds ≥ 0"
        : "ожидается целое число секунд ≥ 0";
    public static string OptUniqueConflictInvalid(DashboardLanguage l) => IsEn(l)
        ? "expected Skip or Replace"
        : "ожидается Skip или Replace";
    public static string OptHeadersInvalid(DashboardLanguage l) => IsEn(l)
        ? "expected a JSON object with string values"
        : "ожидается JSON-объект со строковыми значениями";
    public static string ThroughputTitle(DashboardLanguage l, string utc, long ok, long fail, long retried) => IsEn(l)
        ? $"{utc}: succeeded {ok}, failed {fail}, retried {retried}"
        : $"{utc}: успешно {ok}, ошибок {fail}, повторов {retried}";
    public static string ValExpectedObject(DashboardLanguage l) => IsEn(l) ? "expected an object" : "ожидается объект";
    public static string ValRequired(DashboardLanguage l) => IsEn(l) ? "required field" : "обязательное поле";
    public static string ValNotNull(DashboardLanguage l) => IsEn(l) ? "cannot be null" : "не может быть null";
    public static string ValExpectedString(DashboardLanguage l) => IsEn(l) ? "expected a string" : "ожидается строка";
    public static string ValExpectedIso(DashboardLanguage l) => IsEn(l) ? "expected an ISO 8601 timestamp" : "ожидается дата-время ISO 8601";
    public static string ValExpectedUuid(DashboardLanguage l) => IsEn(l) ? "expected a UUID" : "ожидается UUID";
    public static string ValExpectedInteger(DashboardLanguage l) => IsEn(l) ? "expected an integer" : "ожидается целое число";
    public static string ValExpectedNumber(DashboardLanguage l) => IsEn(l) ? "expected a number" : "ожидается число";
    public static string ValExpectedBool(DashboardLanguage l) => IsEn(l) ? "expected true or false" : "ожидается true или false";
    // Audit log
    public static string NoAuditLogs(DashboardLanguage l) => IsEn(l) ? "No audit entries" : "записей аудита нет";
    public static string ActorHeader(DashboardLanguage l) => IsEn(l) ? "Actor" : "Актор";
    public static string TargetHeader(DashboardLanguage l) => IsEn(l) ? "Target" : "Цель";
    public static string DetailsHeader(DashboardLanguage l) => IsEn(l) ? "Details" : "Детали";
    public static string ClientIpHeader(DashboardLanguage l) => IsEn(l) ? "Client IP" : "IP клиента";
    public static string TraceIdHeader(DashboardLanguage l) => IsEn(l) ? "Trace ID" : "Trace ID";
    public static string FilterByActorPlaceholder(DashboardLanguage l) => IsEn(l) ? "actor" : "актор";
    public static string FilterByTargetTypePlaceholder(DashboardLanguage l) => IsEn(l) ? "target type" : "тип цели";
    public static string FilterByTargetIdPlaceholder(DashboardLanguage l) => IsEn(l) ? "target id" : "id цели";

    public static string ValEnumInvalid(DashboardLanguage l) => IsEn(l) ? "value is not in the list" : "значение не из списка";
}
