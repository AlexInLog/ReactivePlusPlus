//                  ReactivePlusPlus library
//
//          Copyright Aleksey Loginov 2023 - present.
// Distributed under the Boost Software License, Version 1.0.
//    (See accompanying file LICENSE_1_0.txt or copy at
//          https://www.boost.org/LICENSE_1_0.txt)
//
// Project home: https://github.com/AlexInLog/ReactivePlusPlus
//

#pragma once

#include <rpp/schedulers/fwd.hpp>

#include <rpp/disposables/details/base_disposable.hpp>
#include <rpp/disposables/disposable_wrapper.hpp>
#include <rpp/schedulers/current_thread.hpp>
#include <rpp/schedulers/details/queue.hpp>
#include <rpp/schedulers/details/worker.hpp>
#include <rpp/utils/functors.hpp>

#include <atomic>
#include <functional>
#include <optional>

namespace rpp::schedulers
{
    /**
     * @brief scheduler which schedules execution via queueing tasks, but execution of tasks should be manually dispatched
     * @warning you need manually dispatch events for this scheduler in some thread.
     *
     * @details To dispatch from an event loop that sleeps while no task is due (for example a UI message loop), set a callback with
     * `set_on_earliest_task_changed` and use `next_time_point` to know when to wake up.
     *
     * @ingroup schedulers
     */
    class run_loop final
    {
        class worker_strategy;

        class state_t final : public rpp::details::base_disposable
        {
        public:
            ~state_t() noexcept override { dispose(); }

            template<typename... Args>
            void emplace_and_notify(time_point timepoint, Args&&... args)
            {
                if (is_disposed())
                    return;

                bool is_earliest{};
                {
                    std::lock_guard lock{m_mutex};
                    is_earliest = m_has_on_earliest_task_changed.load(std::memory_order_acquire) && (m_queue.is_empty() || timepoint < m_queue.top()->get_timepoint());
                    m_queue.emplace(timepoint, std::forward<Args>(args)...);
                }
                m_cv.notify_one();

                if (is_earliest)
                    notify_earliest_task_changed();
            }

            void set_on_earliest_task_changed(std::function<void()> callback)
            {
                std::lock_guard lock{m_on_earliest_task_changed_mutex};
                m_has_on_earliest_task_changed.store(static_cast<bool>(callback), std::memory_order_release);
                m_on_earliest_task_changed = std::move(callback);
            }

            std::optional<time_point> next_time_point()
            {
                std::lock_guard lock{m_mutex};
                if (m_queue.is_empty())
                    return std::nullopt;
                return m_queue.top()->get_timepoint();
            }

            std::shared_ptr<details::schedulable_base> pop(bool wait)
            {
                while (!is_disposed())
                {
                    std::unique_lock lock{m_mutex};
                    m_cv.wait(lock, [&] { return !wait || is_disposed() || !m_queue.is_empty(); });

                    if (is_disposed())
                        break;

                    const auto now = worker_strategy::now();
                    if (is_any_ready_schedulable_unsafe(now))
                        return m_queue.pop();

                    if (!wait)
                        break;

                    // Sleep until the current top is due, and wake as soon as the top changes
                    // (an earlier schedulable was queued), so the loop recomputes the wait.
                    // The copy keeps the waited-for top alive, so its address cannot be reused
                    // by a newly queued schedulable while we wait.
                    const auto top = m_queue.top();
                    m_cv.wait_until(lock, top->get_timepoint(), [&]() { return is_disposed() || m_queue.is_empty() || m_queue.top().get() != top.get() || m_queue.top()->is_disposed() || m_queue.top()->get_timepoint() <= worker_strategy::now(); });
                }
                return {};
            }

            bool is_any_ready_schedulable()
            {
                std::lock_guard lock{m_mutex};
                return is_any_ready_schedulable_unsafe();
            }

            bool is_empty()
            {
                std::lock_guard lock{m_mutex};
                return m_queue.is_empty();
            }

        private:
            void notify_earliest_task_changed()
            {
                std::lock_guard lock{m_on_earliest_task_changed_mutex};
                if (m_on_earliest_task_changed)
                    m_on_earliest_task_changed();
            }

            bool is_any_ready_schedulable_unsafe(time_point now = worker_strategy::now()) const
            {
                return !m_queue.is_empty() && (m_queue.top()->is_disposed() || m_queue.top()->get_timepoint() <= now);
            }

            void base_dispose_impl(interface_disposable::Mode) noexcept override
            {
                {
                    std::lock_guard lock{m_mutex};
                    m_queue = details::schedulables_queue<worker_strategy>{};
                }
                m_cv.notify_one();
            }

        private:
            std::mutex                                   m_mutex{};
            details::schedulables_queue<worker_strategy> m_queue{};

            std::condition_variable m_cv{};

            std::mutex            m_on_earliest_task_changed_mutex{};
            std::function<void()> m_on_earliest_task_changed{};
            std::atomic_bool      m_has_on_earliest_task_changed{};
        };

        class worker_strategy
        {
        public:
            worker_strategy(const std::weak_ptr<state_t>& state)
                : m_state{state}
            {
            }

            template<rpp::schedulers::constraint::schedulable_handler Handler, typename... Args, constraint::schedulable_fn<Handler, Args...> Fn>
            void defer_to(time_point tp, Fn&& fn, Handler&& handler, Args&&... args) const
            {
                if (const auto shared = m_state.lock())
                    shared->emplace_and_notify(tp, std::forward<Fn>(fn), std::forward<Handler>(handler), std::forward<Args>(args)...);
            }

            static rpp::schedulers::time_point now() { return details::now(); }

        private:
            std::weak_ptr<state_t> m_state;
        };

    public:
        bool is_empty() const
        {
            return m_state->is_empty();
        }

        bool is_any_ready_schedulable() const
        {
            return m_state->is_any_ready_schedulable();
        }

        void dispatch_if_ready() const
        {
            dispatch_impl(false);
        }

        void dispatch() const
        {
            dispatch_impl(true);
        }

        rpp::schedulers::worker<worker_strategy> create_worker() const
        {
            return rpp::schedulers::worker<worker_strategy>{m_state};
        }

        /**
         * @brief Sets the callback that is called after a task is scheduled that is due before every other scheduled task, also when no
         * other task was scheduled. A task that a dispatch schedules again counts too.
         *
         * @details The callback runs on the thread that schedules the task, after the task is queued and outside the lock of the queue,
         * so it can wake up the thread that dispatches. It must not schedule to this run_loop nor set the callback. After this function
         * returns, the previous callback is not running and is not called anymore. A task that another thread schedules while this
         * function runs may not be reported, so check `next_time_point` after setting the callback. An empty function removes the
         * callback.
         */
        void set_on_earliest_task_changed(std::function<void()> callback) const
        {
            m_state->set_on_earliest_task_changed(std::move(callback));
        }

        /**
         * @brief Time point of the earliest scheduled task, or `std::nullopt` when no task is scheduled.
         */
        std::optional<time_point> next_time_point() const
        {
            return m_state->next_time_point();
        }

    private:
        void dispatch_impl(bool wait) const
        {
            if (auto top = m_state->pop(wait))
            {
                if (top->is_disposed())
                    return;

                if (const auto timepoint = (*top)())
                    m_state->emplace_and_notify(timepoint.value(), std::move(top));
            }
        }

    private:
        std::shared_ptr<state_t> m_state = std::make_shared<state_t>();
    };
} // namespace rpp::schedulers
