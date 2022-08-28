defmodule Sender do
  @moduledoc """
  Documentation for `Sender`.
  """

  def send_email("bad@world.com" = email), do:
    raise "Ooops, couldn't send the email to #{email}!"

  def send_email(email) do
    Process.sleep(3000)
    IO.puts("Email to #{email} sent")
    {:ok, "email_sent"}
  end

  def send_long_email(email) do
    Process.sleep(25000)
    send_email(email)
  end

  def supervised_notify_all(emails) do
    Sender.EmailTaskSupervisor
    |> Task.Supervisor.async_stream_nolink(emails, &send_email/1)
    |> Enum.to_list()
  end

  def async_stream_notify_all(emails) do
    emails
    |> Task.async_stream(&send_email/1)
    |> Enum.to_list()
  end

  def await_notify_all(emails) do
    emails
    |> Enum.map(fn email ->
      Task.async(fn ->
        send_email(email)
      end)
    end)
    |> Enum.map(&Task.await/1)
  end

  def async_notify_all(emails) do
    Enum.each(emails, fn email ->
      Task.start(fn ->
        send_email(email)
      end)
    end)
  end

  def sync_notify_all(emails) do
    Enum.each(emails, &send_email/1)
  end

end
