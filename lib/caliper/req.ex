defmodule Caliper.Req do
  @moduledoc """
  Telemetry for [Req](https://hexdocs.pm/req), which emits none of its own.

      Req.new(base_url: "https://api.stripe.com")
      |> Caliper.Req.attach(client: "stripe")

  Attach the matching integration to turn the events into metrics:

      integration Caliper.Integrations.Req

  ## Why this exists

  Req is a pipeline over Finch, and it publishes no telemetry events — its docs
  point at `Finch.Telemetry` instead, and `:finch_private` exists so a caller
  can smuggle labels down to it. That covers the *transport*: connect, pool
  queueing, one wire attempt. It cannot describe the call the application
  actually made, because three of Req's headline features happen above Finch:

    * **Retries.** `Req.Steps.retry/1` re-enters the adapter, so one
      `Req.request/1` that retries three times is four Finch requests. Finch
      reports four durations and no notion that they were one logical call.
    * **Redirects.** Same shape, and the later hops have a different host.
    * **Status.** Req drives Finch through `Finch.stream_while/5`, so the
      `[:finch, :request, :stop]` result is Req's internal accumulator rather
      than a `%Finch.Response{}`. Status has to come from `[:finch, :recv, :stop]`,
      which is per wire attempt and absent entirely on HTTP/2.

  So this module measures the *call*: one event per `Req.request/1`, total
  wall time including every retry, every redirect and the backoff sleeps
  between them, tagged with the final status and counting the hops it took.

  Run it alongside `Caliper.Integrations.Finch` rather than instead of it. The
  two answer different questions, and `req_requests_total` diverging from
  `finch_requests_total` *is* the retry rate.

  ## The route label

  `route` is read, in order, from:

    1. the `:caliper_route` private key, if the caller set one;
    2. `:path_params_template` — the private key Req itself writes in
       `Req.Steps.put_path_params/1` — so a request built the idiomatic way is
       labelled correctly with no extra work:

           Req.get!(req, url: "/users/:id", path_params: [id: id])
           #=> route="/users/:id"

    3. `"none"`.

  Never the live path. `/users/8f3a…` is unbounded, and an HTTP client is the
  one place in an application where a URL may come from user input.

  ## What the tags describe

  Method, host and route are captured **before** the request runs and are not
  updated by redirects, so a series describes the endpoint the application
  asked for. The alternative — labelling by the final hop — lets a redirect
  chain mint series for hosts the application never named, which is both a
  cardinality leak and, for a client that fetches user-supplied URLs, an
  attacker-controlled one. `redirects` carries the hop count instead.

  `status` is the status of the response the caller finally received.

  ## Limits

    * `into:` streaming responses complete after the step returns, so their
      duration covers headers, not the body.
    * `http_errors: :raise` raises inside the response pipeline, which escapes
      past this step: those calls are not counted.
    * Body bytes are deliberately absent. After `decompress_body` and
      `decode_body` the size is neither what crossed the wire nor the payload
      the caller sees. `Caliper.Integrations.Finch` has the wire bytes.
  """

  # Req is an optional dependency. These calls are unreachable unless the
  # caller has one to attach to.
  @compile {:no_warn_undefined, Req.Request}

  @private_key :caliper_req
  @route_key :caliper_route
  @step_names [:caliper_start, :caliper_label, :caliper_stop, :caliper_error]
  @stop [:caliper, :req, :stop]
  @exception [:caliper, :req, :exception]

  @no_route "none"
  @unknown "unknown"

  @doc """
  Attaches the measurement steps to a `%Req.Request{}`.

  ## Options

    * `:client` — a stable name for this upstream, exported as the `client`
      tag. Defaults to `"default"`. Give each third-party API its own, so one
      slow vendor is visible without relying on `host`.
    * `:route` — a fixed route label for every request made with this struct,
      for a client that talks to a single endpoint. A per-request
      `:caliper_route` private still wins.

  ## Examples

      req = Req.new(base_url: "https://api.github.com") |> Caliper.Req.attach(client: "github")
      Req.get!(req, url: "/repos/:owner/:repo", path_params: [owner: "elixir-lang", repo: "elixir"])

  A one-off route label, where `path_params` is not in play:

      req
      |> Req.Request.put_private(:caliper_route, "/search")
      |> Req.get!(url: "/search?q=\#{query}")
  """
  @spec attach(Req.Request.t(), keyword()) :: Req.Request.t()
  # `is_struct/2` rather than `%Req.Request{}`: a struct pattern is a
  # compile-time reference to the module, so it makes this file impossible to
  # compile for a consumer that does not depend on Req — which is every
  # consumer, since Req is optional. The guard compiles to a `__struct__` map
  # match against a bare atom and needs nothing loaded.
  def attach(request, opts \\ []) when is_struct(request, Req.Request) do
    client = to_string(Keyword.get(opts, :client, "default"))
    route = opts |> Keyword.get(:route) |> normalize_route()

    request
    # Req appends steps by name without replacing same-named ones, so a client
    # that is attached twice — a shared base client refined per call site —
    # would emit two events per request and silently double every counter.
    # Dropping ours first makes a second `attach/2` a reconfiguration instead.
    |> detach()
    # MFA steps rather than closures: a `%Req.Request{}` is frequently built
    # once and reused across processes, and a captured closure would hold the
    # defining module's version.
    #
    # Two request steps, at opposite ends of the pipeline, because the clock
    # and the labels want different vantage points. `encode_body` and
    # `compress_body` are real work — JSON-encoding or gzipping a large body is
    # not free — so the clock starts before them. But `put_base_url` and
    # `put_path_params` are what produce a resolvable host and a route
    # template, so the labels can only be read after them.
    |> Req.Request.prepend_request_steps(
      caliper_start: {__MODULE__, :start_step, [client, route]}
    )
    |> Req.Request.append_request_steps(caliper_label: {__MODULE__, :label_step, []})
    |> Req.Request.append_response_steps(caliper_stop: {__MODULE__, :stop_step, []})
    |> Req.Request.append_error_steps(caliper_error: {__MODULE__, :error_step, []})
  end

  @doc """
  Removes the measurement steps from a `%Req.Request{}`.

  Rarely needed directly: `attach/2` calls it so that re-attaching replaces
  rather than duplicates. Useful to exclude one call from the metrics.
  """
  @spec detach(Req.Request.t()) :: Req.Request.t()
  def detach(request) when is_struct(request, Req.Request) do
    %{
      request
      | request_steps: Enum.reject(request.request_steps, &ours?/1),
        response_steps: Enum.reject(request.response_steps, &ours?/1),
        error_steps: Enum.reject(request.error_steps, &ours?/1)
    }
  end

  defp ours?({name, _step}), do: name in @step_names

  @doc false
  @spec start_step(Req.Request.t(), String.t(), String.t() | nil) :: Req.Request.t()
  def start_step(request, client, route) when is_struct(request, Req.Request) do
    case Req.Request.get_private(request, @private_key) do
      # Retries and redirects re-enter through `Req.Request.run_request/1`.
      # Req 0.7 runs that from the head of `request_steps`, so every request
      # step — this one included — runs again on each attempt; Req 0.5 resumed
      # from a cursor and did not. The guard is what makes the measurement
      # mean "the whole call" on both, rather than "the last attempt" on one.
      nil ->
        Req.Request.put_private(request, @private_key, {
          System.monotonic_time(),
          client,
          route
        })

      _already_started ->
        request
    end
  end

  @doc false
  # Freezes the labels at the last moment before the adapter runs, so a
  # redirect chain cannot retag the series with hosts the caller never named.
  @spec label_step(Req.Request.t()) :: Req.Request.t()
  def label_step(request) when is_struct(request, Req.Request) do
    case Req.Request.get_private(request, @private_key) do
      {start, client, route} ->
        Req.Request.put_private(request, @private_key, {
          start,
          client,
          method(request),
          host(request),
          route(request, route)
        })

      _labelled_or_absent ->
        request
    end
  end

  @doc false
  @spec stop_step({Req.Request.t(), Req.Response.t()}) ::
          {Req.Request.t(), Req.Response.t()}
  def stop_step({request, response})
      when is_struct(request, Req.Request) and is_struct(response, Req.Response) do
    emit(@stop, request, %{status: response.status})
    {request, response}
  end

  @doc false
  @spec error_step({Req.Request.t(), Exception.t()}) :: {Req.Request.t(), Exception.t()}
  def error_step({request, %{__exception__: true} = exception})
      when is_struct(request, Req.Request) do
    emit(@exception, request, %{kind: :error, reason: exception.__struct__})
    {request, exception}
  end

  defp emit(event, request, metadata) do
    case Req.Request.get_private(request, @private_key) do
      {start, client, method, host, route} ->
        execute(event, start, request, metadata, client, method, host, route)

      # A request step that halts with a response — `cache` on a fresh 304, or
      # a `Req.Test` stub — short-circuits before the label step. No adapter
      # ran, so there is no redirect to guard against and the request can be
      # read directly.
      {start, client, route} ->
        execute(
          event,
          start,
          request,
          metadata,
          client,
          method(request),
          host(request),
          route(request, route)
        )

      # `attach/2` prepends the start step, so this means the pipeline was
      # halted before any step of ours ran. Nothing was measured.
      nil ->
        :ok
    end
  end

  defp execute(event, start, request, metadata, client, method, host, route) do
    :telemetry.execute(
      event,
      %{
        duration: System.monotonic_time() - start,
        # Written by `Req.Steps.retry/1` and `Req.Steps.redirect/1` on the same
        # struct they re-enter with, so by the time a response reaches us they
        # hold the totals for the whole call.
        retries: Req.Request.get_private(request, :req_retry_count, 0),
        redirects: Req.Request.get_private(request, :req_redirect_count, 0)
      },
      Map.merge(metadata, %{client: client, method: method, host: host, route: route})
    )
  end

  # `Req.Request.t()` declares `method: atom()` and Req normalizes it before
  # any step runs, so there is no non-atom case to fall back from.
  defp method(%{method: method}), do: method |> Atom.to_string() |> String.upcase()

  # `URI.host` *is* nillable — a relative URL that never reached
  # `put_base_url` has none — so this fallback is reachable, unlike the one
  # above.
  defp host(%{url: %URI{host: host}}) when is_binary(host), do: host
  defp host(_request), do: @unknown

  defp route(request, attached_route) do
    with nil <- Req.Request.get_private(request, @route_key),
         nil <- attached_route,
         # Written by `Req.Steps.put_path_params/1`, and the reason the common
         # case needs no configuration at all.
         nil <- Req.Request.get_private(request, :path_params_template) do
      @no_route
    else
      route -> normalize_route(route) || @no_route
    end
  end

  defp normalize_route(nil), do: nil
  defp normalize_route(route) when is_binary(route), do: route
  defp normalize_route(route), do: to_string(route)
end
