#include "job_table.h"
#include <atomic>
#include <iostream>
#include <thread>

static int failed = 0;
static void check(bool ok, const std::string& name) {
    std::cout << (ok ? "[OK]   " : "[FAIL] ") << name << "\n";
    if (!ok) ++failed;
}

// Контрольний сценарій з методички
static void scenario() {
    JobTable t;
    check(t.submit("J1", "A", 5, 'L') == "OK", "A: SUBMIT J1 5 L");
    check(t.submit("J2", "B", 2, 'H') == "OK", "B: SUBMIT J2 2 H");
    check(t.submit("J3", "C", 3, 'L') == "OK", "C: SUBMIT J3 3 L");
    check(t.submit("J4", "B", 4, 'H') == "OK", "B: SUBMIT J4 4 H");
    check(!t.takeNext(), "до START нічого не призначається");
    check(t.cancel("J4", "A") == "CONFLICT", "A: CANCEL J4 -> CONFLICT");
    check(t.cancel("J4", "B") == "OK", "B: CANCEL J4 -> OK");

    t.start();
    auto a = t.takeNext();
    auto b = t.takeNext();
    check(a && a->id == "J2" && a->printer == 1, "перше: J2 на P1");
    check(b && b->id == "J1" && b->printer == 2, "друге: J1 на P2");
    check(!t.takeNext(), "обидва принтери зайняті, J3 чекає");
    check(t.cancel("J1", "A") == "BAD_STATE", "CANCEL під час друку -> BAD_STATE");
    check(t.finish("J2"), "J2 завершено");
    auto c = t.takeNext();
    check(c && c->id == "J3" && c->printer == 1, "третє: J3 на вільний P1");
    t.finish("J1");
    t.finish("J3");

    auto all = t.list();
    check(all.size() == 4 && all[0].state == State::DONE &&
          all[1].state == State::DONE && all[2].state == State::DONE &&
          all[3].state == State::CANCELLED, "J1, J2, J3 DONE, J4 CANCELLED");
}

static void errors() {
    JobTable t;
    check(t.submit("X", "A", 0, 'L') == "BAD_REQUEST", "0 сторінок");
    check(t.submit("X", "A", 101, 'L') == "BAD_REQUEST", "101 сторінка");
    check(t.submit("X", "A", 1, 'Z') == "BAD_REQUEST", "пріоритет Z");
    check(t.cancel("X", "A") == "NOT_FOUND", "CANCEL неіснуючого");
    t.submit("X", "A", 1, 'L');
    check(t.submit("X", "B", 1, 'L') == "DUPLICATE", "повторний ID");
    for (int i = 1; i < 20; ++i) t.submit("N" + std::to_string(i), "A", 1, 'L');
    check(t.submit("N20", "A", 1, 'L') == "BUSY", "21-ше завдання -> BUSY");
}

// CANCEL і takeNext одночасно: має виграти рівно один
static void race() {
    int wrong = 0;
    for (int i = 0; i < 2000; ++i) {
        JobTable t;
        t.submit("J", "A", 1, 'L');
        t.start();
        std::atomic<bool> go{false};
        bool cancelled = false, taken = false;
        std::thread t1([&] { while (!go) {} cancelled = t.cancel("J", "A") == "OK"; });
        std::thread t2([&] { while (!go) {} taken = t.takeNext().has_value(); });
        go = true;
        t1.join();
        t2.join();
        if (cancelled == taken) ++wrong;
    }
    check(wrong == 0, "гонка CANCEL / takeNext, 2000 спроб");
}

int main() {
    scenario();
    errors();
    race();
    std::cout << (failed ? "Є ПОМИЛКИ\n" : "Усе добре\n");
    return failed ? 1 : 0;
}
