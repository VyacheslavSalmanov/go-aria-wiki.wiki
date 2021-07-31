# Что такое Lachesis

Lachesis - это библиотека программного обеспечения с открытым исходным кодом, предназначенная для разработчиков, которые хотят создавать мобильные и прочие одноранговые (p2p) приложения без необходимости реализации собственного алгоритма консенсуса с нуля.

Lachesis предназначен для простого подключения к любому блокчейн-узлу, написанному на Golang или на любом другом языке, обладающем необходимой оболочкой. Разработчики могут сосредоточиться на построении логики приложения и просто интегрировать Lachesis, чтобы реализовать аспект репликации базы данных. В принципе, Lachesis обрабатывает согласованные сообщения от других узлов и гарантирует, что все обрабатывают одни и те же команды в одном и том же порядке. Для этого он использует алгоритм консенсуса DAG aBFT.

Lachesis предоставляет:

* **Асинхронность**: У участников есть возможность обрабатывать команды в разное время.
* **Отсутствие лидера**: Ни один участник не играет "особой" роли.
* **Византийская отказоустойчивость**: Поддерживает работу сети при наличии трети неисправных узлов, в том числе ведущих вредоносную активность в сети.
* Выходная информация Lachesis может быть использована немедленно, не нужно дожидаться подтверждения блоков и т.д.

![](https://github.com/Fantom-foundation/go-opera/wiki/images/lachesis_consensus1.png)

# Описание

Lachesis - это основанный на DAG протокол консенсуса aBFT с гарантированной завершенностью. Протокол Lachesis не имеет лидера, обеспечивая полную асинхронность, отсутствие циклического выполнения и проверки работоспособности. Каждая подтвержденная транзакция считается завершенной, если только более 1/3 валидаторов не являются византийскими.

Каждый узел Lachesis хранит локальный ациклический ориентированный граф (DAG), состоящий из блоков событий, каждый из которых содержит транзакции. В этой вики термины "событие" и "блок событий" иногда используются взаимозаменяемо. DAG, фиксирующий отношение `happens-before` между событиями, используется для вычисления точного конечного порядка событий (и, следовательно, транзакций) независимо на каждом узле.

События делятся на подтвержденные и неподтвержденные. Новые события не подтверждаются. В то время как обычно все события из последних 2-3 и более кадров подтверждаются. “Честные” узлы могут вычислить точный порядок подтвержденных событий. Неподтвержденные события могут быть упорядочены только частично.

Консенсус приводит к формированию пакетов подтвержденных событий, каждый такой пакет событий называется блоком. Блоки (или завершенные блоки), формирующие конечную цепочку, вычисляются из блоков событий независимо на каждом узле. В отличие от PoW, циклических PoS, монетный PoS и синхронизированного консенсуса BFT, узлы не отправляют блоки друг другу. Между узлами синхронизируются только события. Валидаторы сети не голосуют за конкретное состояние сети. Вместо этого они периодически обмениваются с остальными пирами транзакциями и событиями, которые могут отслеживать в сети. 

В отличие от синхронизированного BFT (например, pBFT), Lachesis не используют новые события на текущих выборах. Вместо этого они одновременного используют для голосования события в 2-3 и более предыдущих виртуальных выборах. Это приводит к созданию меньшего количества консенсусных сообщений, так как одно и то же событие повторно используется на разных выборах. Следовательно, Lachesis достигает более низкого TTF и меньших накладных расходов на согласование по сравнению с синхронизированным BFT.

# Определения

`validator` - узел, который имеет право создавать новые события

`Atropos` - корень, который был выбран заголовком блока

`decided frame` - кадр, в котором определен свой Atropos. Другими словами, это кадр, который был переведен в блок окончательного блокчейна.

`subgraph of event A` - граф, содержащий события, наблюдаемые A. Другими словами, это график, который содержит только event A и его предков. 

`Кворум` - кворум, определяемый как 2/3  всех участников сети +1.

```go
QUORUM = TotalStake*2/3 + 1
```
 
# forklessCause(A, B)

`event A is forkless caused by event B` (событие А не имеет разветвления, вызванного событием B) означает:

В подграфе события A событие A не имеет никаких форков от создателя события B, и, по крайней мере, валидаторы Кворума, не являющиеся мошенниками, наблюдали событие B.

Примечание для опытных читателей:

> `forklessCause` это более строгая версия отношения `happened-before`, т.e. eсли B forkless causes A, то B `happened-before` A.

> Тем не менее, в отличие от отношения `happened-before`, `forklessCause` не является транзитивным, потому что он возвращает false, если наблюдается форк. Таким образом, если A не имеет разветвления, вызванного B, а B не имеет разветвления, вызванного C, это не означает, что A не имеет разветвления, вызванного C. Однако, если на графике нет разветвлений, то `forklessCause` всегда транзитивен.

Пусть `forklessHappenedBefore(B,A)` обозначает "событие B произошло до события A и не имело форков". То есть, `B` произошло до `A`, и `подграф события A` не содержит форка от `создателя события B` и, по крайней мере, честные валидаторы Кворума наблюдали событие `B`. Таким образом, `forklessCause(A, B)` эквивалентно `forklessHappenedBefore(B,A)`.


# Корневые события

Событие называется корневым, если оно не имеет разветвления, вызванного корнями `Кворума` предыдущего кадра. Корень начинает новый кадр. Для каждого события номер его кадра не меньше номера кадра собственного родителя. Наименьший возможный номер кадра равен `1`.

```go
func (p *Orderer) calcFrameIdx(e dag.Event, checkOnly bool) (selfParentFrame, frame idx.Frame) { 
    selfParentFrame = idx.Frame(0) 
    if e.SelfParent() != nil { 
        selfParentFrame = p.input.GetEvent(*e.SelfParent()).Frame() 
}
```

```go
// Note: we cannot "skip" frames and also we must check that event is caused by 2/3W+1 roots at F, even if one
// of the parents has a frame >= F+1
// The reason of those checks is that "forkless caused" relation isn't transitive in a case if there's at least one
// cheater

maxFrameToCheck := selfParentFrame + 100
if checkOnly {
	maxFrameToCheck = e.Frame()
}

var f idx.Frame
for f = selfParentFrame; f < maxFrameToCheck && p.forklessCausedByQuorumOn(e, f); f++ {
}
if f == 0 {
	f = 1
}
return selfParentFrame, f
}
```

Валидатор может выбрать новый корень и кадр для события, основываясь на следующих требованиях:

```go
// calculate frame number
function calcFrameNumber(e Event)
    // e.selfParent.Frame is 1 if no self-parent
    for f = e.selfParent.Frame; e is forklessCaused by {QUORUM} roots on frame f; f++ {}
    return f
```

Примечание для опытных читателей:

> Определение корней первоначально было взято из результатов многораундовых выборов. Их поведение можно описать следующим образом:

> Подобно разделению выборов на раунды, график разделяется на кадры. Корни в кадрах участвуют в выборе всех корней в предыдущих кадрах. Корни можно рассматривать как виртуальных избирателей в кадре, которые либо НАПРЯМУЮ голосуют ЗА/ПРОТИВ корней в предыдущем кадре, либо голосуют ЗА/ПРОТИВ корня в прошлом кадре КАК БОЛЬШИНСТВО наблюдаемых голосов от корней в предыдущем кадре.

### Пример корней

В следующем примере показана группа DAG сети, состоящая из 4 валидаторов (Алиса, Боб, Кэрол и Дейв).

Метка каждой вершины имеет вид [идентификатор валидатора][номер кадра].[порядковый номер события]. Первая буква представляет идентификатор валидатора. Заглавная буква показывает, что событие является корнем. Первое число - номер кадра, а второе число - порядковый номер события. Например, вершина "A1.01" является корневым блоком событий (верхний регистр A) валидатора Алисы (A) в кадре 1, а порядковый номер события равен 01.

Примеры логики корней:

* A1.01-это корень, потому что это первое событие Алисы.
* a1.03 не является корнем, потому что, хотя он и наблюдает 3 корня в кадре 1 (A1.01, C1.01, D1.01), он не имеет разветвления, вызванного только 1 корнем в кадре 1 (A1.01).
* A2.04-это корень, потому что он не имеет разветвления, вызванного по крайней мере 3 корнями в кадре 1 (A1.01, B1.01, D1.01). Он оказывается в новом кадре 2.

![](https://github.com/Fantom-foundation/go-opera/wiki/images/roots1.png)

# Механизм консенсуса

Во время соединения каждого корня y выполняется одна итерация внутреннего цикла. Процедура вычисляет разметку графика таким образом, чтобы каждому корню был присвоен одна из меток {определен как кандидат / определен как не кандидат} или специальное временное состояние {не определен}. Как только узел определяет корень одной из меток, та же метка присваивается корню всеми остальными узлами, если только более 1/3 узлов не являются византийскими. Это основное свойство алгоритма консенсуса Lachesis.

```go
function decideRoots
    for x range roots from lastDecidedFrame + 1
        for y range roots from all frames greater than x.frame
            // y is a root which votes, x is a voting subject root
            round = y.frame - x.frame
            if round == 1
                // y votes positively if x forkless causes y
                y.vote[x] = forklessCause(x, y)
            else
                prevRoots = getRoots(y.frame-1) // contains at least {QUORUM} events, according to the root definition
            
                yesVotes = 0
                noVotes = 0
                for prevRoot range prevRoots
                    if forklessCause(prevRoot, y) == TRUE
                        // count number of positive and negative votes
                        // for x from roots which forkless cause y
                        if prevRoot.vote[x] == TRUE
                            yesVotes = yesVotes + prevRoot.creator.stake
                        else
                            noVotes = noVotes + revRoot.creator.stake
                // y votes likes a majority of roots from previous frame which forkless cause y
                y.vote[x] = (yesVotes - noVotes) >= 0
                if yesVotes >= QUORUM
                    x.candidate = TRUE // decided as a candidate
                    decidedRoots[x.validator] = x
                    break	
                if noVotes >= QUORUM
                    x.candidate = FALSE // decided as a non-candidate
                    decidedRoots[x.validator] = x
                    break
```

В приведенном выше алгоритме избиратели являются валидаторами. Сначала валидаторы сортируются по сумме их доли, а затем по их идентификатору. Эта сортировка не влияет на вознаграждение валидаторов и не дает никаких других преимуществ.

Atropos выбирается в качестве первого корня {определен как кандидат},  "первый" определяется в порядке, описанном выше. Стоит отметить, что Atropos может быть выбран, когда не все корни в кадре определены - если есть много валидаторов, то это позволит определить кадры гораздо быстрее и, следовательно, сократить TTF (время до завершения).

```go
function chooseAtropos
    for validator range sorted validators
        root = decidedRoots[validator]
        if root == NULL // not decided
            return nil // frame isn't decided yet
        if root.candidate == TRUE
            return root // found Atropos
        if root.candidate == FALSE
            continue
```

Здесь краткое объяснение алгоритма и разметки показано следующим образом:

* Если корень получил `V` голосов >= `Кворум` за метку, то для любого другого корня в следующем кадре его `prevRoots` (содержат по крайней мере события `Кворума`, согласно определению корня) будут перекрываться числом `V`, и в результате перекрытие будет содержать более 1/2 `prevRoots`. Крайне важно, чтобы `Кворум` составлял 2/3+1 участников, а не только 2/3. Условие подразумевает, что ВСЕ корни на следующем кадре будут единогласно голосовать за одну и ту же метку.
* Вредоносный валидатор может иметь несколько корней в одном кадре (из-за форков). Но из-за отношения `forklessCause` и того, что не более 1/3 участников являются византийскими, только один из корней может проголосовать "ЗА". Алгоритм присваивает метку только начиная со второго раунда, поэтому предварительные корни будут "отфильтрованы" отношением `forklessCause`, чтобы предотвратить принятие иного решения из-за разветвлений.
* Если корень получил хотя бы один голос "ЗА", то он существует на графике. Несуществующие события (от валидатора вне сети) единогласно получат голос “ПРОТИВ”. Таким образом, несуществующему событию не может быть присвоена метка {выбран в качестве кандидата}, и, следовательно, оно не сможет стать Atropos.
* Технически выборы могут затянуться на целую вечность. Однако на практике выборы заканчиваются в основном во 2-м или 3-м раунде.
* Можно было бы добавлять раунд с псевдослучайными голосами каждый n-ый раунд, но это может привести к дополнительной сложности.

# Пример вычисления Atropos

Следующий пример может быть запущен командой `go test ./abft -run TestLachesisRandomRoots -v` в репозитории lachesis-base.

Сетевые параметры примера: 4 валидатора с равными долями, максимальное количество родительских вершин - 2.

### ASCII схема
Ниже приведен пример DAG, написанный в формате ASCII. Каждое событие имеет название, начинающееся с буквы, которая обозначает идентификатор валидатора. Буква пишется в верхнем регистре, если событие является корневым. После первой буквы следует номер кадра, а затем порядковый номер события.

Если при чтении схемы ASCII возникает проблема, вы можете обратиться к разделу "Шаги" ниже, чтобы определить список родителей события.

```
A1.01    
 ║         ║        
 ╠════════ B1.01    
 ║         ║         ║        
 ╠════════─╫─═══════ C1.01    
 ║         ║         ║         ║        
 ╠════════─╫─═══════─╫─═══════ D1.01    
 ║         ║         ║         ║        
 a1.02════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ║         b1.02════─╫─════════╣        
 ║         ║         ║         ║        
 ║         ║         c1.02═════╣        
 ║         ║         ║         ║        
 a1.03════─╫─════════╣         ║        
 ║         ║         ║         ║        
 ╠════════ B2.03     ║         ║        
 ║         ║║        ║         ║        
 ║         ║╚═══════─╫─═══════ d1.02    
 ║         ║         ║         ║        
 ║         ║         C2.03═════╣        
 ║         ║         ║         ║        
 A2.04════─╫─════════╣         ║        
 ║         ║         ║         ║        
 ║         b2.04═════╣         ║        
 ║         ║║        ║         ║        
 ║         ║╚═══════─╫─═══════ D2.03    
 ║         ║         ║         ║        
 ║         ║         c2.04═════╣        
 ║         ║         ║         ║        
 ║         ║         ╠════════ d2.04    
 ║         ║         ║         ║        
 A3.05════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ╠════════ B3.05     ║         ║        
 ║         ║         ║         ║        
 ║         ╠════════ C3.05     ║        
 ║         ║         ║         ║        
 ║         ╠════════─╫─═══════ D3.05    
 ║         ║         ║         ║        
 a3.06════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ║         b3.06════─╫─════════╣        
 ║         ║         ║         ║        
 ║         ║         c3.06═════╣        
 ║         ║         ║         ║        
 ║         B4.07═════╣         ║        
 ║         ║         ║         ║        
 ║         ║         ╠════════ d3.06    
 ║         ║         ║         ║        
 A4.07════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 a4.08═════╣         ║         ║        
 ║║        ║         ║         ║        
 ║╚═══════─╫─═══════ C4.07     ║        
 ║         ║         ║         ║        
 ║         b4.08═════╣         ║        
 ║         ║         ║         ║        
 a4.09═════╣         ║         ║        
 ║3        ║         ║         ║        
 ║╚═══════─╫─═══════─╫─═══════ D4.07    
 ║         ║         ║         ║        
 ║         ║         c4.08═════╣        
 ║         ║         ║         ║        
 ║         b4.09═════╣         ║        
 ║         ║         ║         ║        
 ║         ╠════════ c4.09     ║        
 ║         ║         ║         ║        
 A5.10════─╫─════════╣         ║        
 ║         ║         ║         ║        
 ╠════════ B5.10     ║         ║        
 ║         ║3        ║         ║        
 ║         ║╚═══════─╫─═══════ d4.08    
 ║║        ║         ║         ║        
 ║╚═══════─╫─═══════─╫─═══════ D5.09    
 ║         ║         ║         ║        
 ║         ║         C5.10═════╣        
 ║         ║         ║         ║        
 ╠════════─╫─═══════─╫─═══════ d5.10    
 ║         ║         ║         ║        
 a5.11════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ╠════════ b5.11     ║         ║        
 ║         ║         ║         ║        
 ║         ╠════════ c5.11     ║        
 ║         ║         ║         ║        
 A6.12════─╫─════════╣         ║        
 ║         ║         ║         ║        
 ║         ╠════════─╫─═══════ d5.11    
 ║         ║         ║         ║        
 ║         b5.12════─╫─════════╣        
 ║         ║         ║         ║        
 ║         ╠════════ C6.12     ║        
 ║         ║         ║         ║        
 ╠════════─╫─═══════─╫─═══════ D6.12    
 ║         ║         ║         ║        
 a6.13════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ║         B6.13════─╫─════════╣        
 ║         ║         ║         ║        
 a6.14═════╣         ║         ║        
 ║║        ║         ║         ║        
 ║╚═══════─╫─═══════ c6.13     ║        
 ║         ║         ║         ║        
 ╠════════─╫─═══════ C7.14     ║        
 ║║        ║         ║         ║        
 ║╚═══════─╫─═══════─╫─═══════ d6.13    
 ║         ║         ║         ║        
 ║         b6.14════─╫─════════╣        
 ║         ║         ║         ║        
 a6.15═════╣         ║         ║        
 ║         ║         ║         ║        
 ║         B7.15═════╣         ║        
 ║         ║║        ║         ║        
 ║         ║╚═══════─╫─═══════ d6.14    
 ║         ║         ║         ║        
 ║         ║         c7.15═════╣        
 ║         ║         ║         ║        
 ╠════════─╫─═══════─╫─═══════ D7.15    
 ║         ║         ║         ║        
 A7.16════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ║         b7.16════─╫─════════╣        
 ║         ║         ║         ║        
 ║         ║         c7.16═════╣        
 ║         ║         ║         ║        
 a7.17════─╫─════════╣         ║        
 ║         ║         ║         ║        
 ║         ║         ╠════════ d7.16    
 ║         ║         ║         ║        
 ║         b7.17════─╫─════════╣        
 ║         ║         ║         ║        
 ║         ║         c7.17═════╣        
 ║         ║         ║         ║        
 a7.18════─╫─════════╣         ║        
 ║         ║         ║         ║        
 ╠════════─╫─═══════ c7.18     ║        
 ║║        ║         ║         ║        
 ║╚═══════─╫─═══════─╫─═══════ d7.17    
 ║         ║         ║         ║        
 ║         B8.18════─╫─════════╣        
 ║         ║         ║         ║        
 ║         b8.19═════╣         ║        
 ║         ║║        ║         ║        
 ║         ║╚═══════─╫─═══════ D8.18    
 ║         ║         ║         ║        
 A8.19════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ╠════════─╫─═══════ C8.19     ║        
 ║         ║         ║         ║        
 ╠════════─╫─═══════─╫─═══════ d8.19    
 ║         ║         ║         ║        
 a8.20════─╫─═══════─╫─════════╣        
 ║         ║         ║         ║        
 ║         B9.20════─╫─════════╣        
 ║         ║         ║         ║        
 ║         ║         C9.20═════╣        
 ║         ║         ║         ║        
 ║         ║         ╠════════ D9.20    
```

### Шаги

Пример логов, созданных консенсусом, приведен ниже. Из логов можно увидеть связи событий и то, какие события были определены как Atropos.

```
Connected event {name=A1.01, parents=[], frame=1, root}
Connected event {name=B1.01, parents=[A1.01], frame=1, root}
Connected event {name=C1.01, parents=[A1.01], frame=1, root}
Connected event {name=D1.01, parents=[A1.01], frame=1, root}
Connected event {name=a1.02, parents=[A1.01, D1.01], frame=1}
Connected event {name=b1.02, parents=[B1.01, D1.01], frame=1}
Connected event {name=c1.02, parents=[C1.01, D1.01], frame=1}
Connected event {name=a1.03, parents=[a1.02, c1.02], frame=1}
Connected event {name=B2.03, parents=[b1.02, a1.03], frame=2, root}
Connected event {name=d1.02, parents=[D1.01, b1.02], frame=1}
Connected event {name=C2.03, parents=[c1.02, d1.02], frame=2, root}
Connected event {name=A2.04, parents=[a1.03, C2.03], frame=2, root}
Connected event {name=b2.04, parents=[B2.03, C2.03], frame=2}
Connected event {name=D2.03, parents=[d1.02, B2.03], frame=2, root}
Connected event {name=c2.04, parents=[C2.03, D2.03], frame=2}
Connected event {name=d2.04, parents=[D2.03, c2.04], frame=2}
Connected event {name=A3.05, parents=[A2.04, d2.04], frame=3, root}
Connected event {name=B3.05, parents=[b2.04, A3.05], frame=3, root}
Connected event {name=C3.05, parents=[c2.04, B3.05], frame=3, root}
Connected event {name=D3.05, parents=[d2.04, B3.05], frame=3, root}
Connected event {name=a3.06, parents=[A3.05, D3.05], frame=3}
Connected event {name=b3.06, parents=[B3.05, D3.05], frame=3}
Connected event {name=c3.06, parents=[C3.05, D3.05], frame=3}
Connected event {name=B4.07, parents=[b3.06, c3.06], frame=4, root}
Connected event {name=d3.06, parents=[D3.05, c3.06], frame=3}
Connected event {name=A4.07, parents=[a3.06, d3.06], frame=4, root}
Connected event {name=a4.08, parents=[A4.07, B4.07], frame=4}
Connected event {name=C4.07, parents=[c3.06, A4.07], frame=4, root}
Connected event {name=b4.08, parents=[B4.07, C4.07], frame=4}
Connected event {name=a4.09, parents=[a4.08, b4.08], frame=4}
Connected event {name=D4.07, parents=[d3.06, A4.07], frame=4, root}
Connected event {name=c4.08, parents=[C4.07, D4.07], frame=4}
Connected event {name=b4.09, parents=[b4.08, c4.08], frame=4}
Connected event {name=c4.09, parents=[c4.08, b4.09], frame=4}
Connected event {name=A5.10, parents=[a4.09, c4.09], frame=5, root}

    Frame 1 is decided: Atropos is D1.01. Election votes:
    Every line contains votes from a root, for each subject. y is yes, n is no. Upper case means 'decided'. '-' means that subject was already decided when root was processed.
    B2.03: ynyy
    C2.03: yyyn
    A2.04: yyyn
    D2.03: ynyy
    A3.05: YnYy
    B3.05: -n-y
    C3.05: -y-y
    D3.05: -y-y
    B4.07: -n-Y
    A4.07: -y--
    C4.07: -y--
    D4.07: -y--
    A5.10: -Y--

    Frame 2 is decided: Atropos is A2.04. Election votes:
    Every line contains votes from a root, for each subject. y is yes, n is no. Upper case means 'decided'. '-' means that subject was already decided when root was processed.
    A3.05: nyyy
    B3.05: nyyy
    D3.05: yyyy
    C3.05: yyyy
    A4.07: yYYY
    B4.07: n---
    D4.07: y---
    C4.07: y---
    A5.10: Y---
    
    Frame 3 is decided: Atropos is D3.05. Election votes:
    Every line contains votes from a root, for each subject. y is yes, n is no. Upper case means 'decided'. '-' means that subject was already decided when root was processed.
    A4.07: yyyy
    B4.07: yyyn
    D4.07: yyyy
    C4.07: yyyy
    A5.10: YYYY

Connected event {name=B5.10, parents=[b4.09, A5.10], frame=5, root}
Connected event {name=d4.08, parents=[D4.07, b4.08], frame=4}
Connected event {name=D5.09, parents=[d4.08, a4.09], frame=5, root}
Connected event {name=C5.10, parents=[c4.09, D5.09], frame=5, root}
Connected event {name=d5.10, parents=[D5.09, A5.10], frame=5}
Connected event {name=a5.11, parents=[A5.10, d5.10], frame=5}
Connected event {name=b5.11, parents=[B5.10, a5.11], frame=5}
Connected event {name=c5.11, parents=[C5.10, b5.11], frame=5}
Connected event {name=A6.12, parents=[a5.11, c5.11], frame=6, root}
Connected event {name=d5.11, parents=[d5.10, b5.11], frame=5}
Connected event {name=b5.12, parents=[b5.11, d5.11], frame=5}
Connected event {name=C6.12, parents=[c5.11, b5.12], frame=6, root}
Connected event {name=D6.12, parents=[d5.11, A6.12], frame=6, root}

    Frame 4 is decided: Atropos is D4.07. Election votes:
    Every line contains votes from a root, for each subject. y is yes, n is no. Upper case means 'decided'. '-' means that subject was already decided when root was processed.
    A5.10: yyyy
    B5.10: yyyy
    D5.09: yyny
    C5.10: yyyy
    A6.12: YYyY
    C6.12: --y-
    D6.12: --Y-

Connected event {name=a6.13, parents=[A6.12, D6.12], frame=6}
Connected event {name=B6.13, parents=[b5.12, D6.12], frame=6, root}
Connected event {name=a6.14, parents=[a6.13, B6.13], frame=6}
Connected event {name=c6.13, parents=[C6.12, a6.13], frame=6}
Connected event {name=C7.14, parents=[c6.13, a6.14], frame=7, root}
Connected event {name=d6.13, parents=[D6.12, a6.13], frame=6}
Connected event {name=b6.14, parents=[B6.13, d6.13], frame=6}
Connected event {name=a6.15, parents=[a6.14, b6.14], frame=6}
Connected event {name=B7.15, parents=[b6.14, C7.14], frame=7, root}
Connected event {name=d6.14, parents=[d6.13, b6.14], frame=6}
Connected event {name=c7.15, parents=[C7.14, d6.14], frame=7}
Connected event {name=D7.15, parents=[d6.14, a6.15], frame=7, root}
Connected event {name=A7.16, parents=[a6.15, D7.15], frame=7, root}
Connected event {name=b7.16, parents=[B7.15, D7.15], frame=7}
Connected event {name=c7.16, parents=[c7.15, D7.15], frame=7}
Connected event {name=a7.17, parents=[A7.16, c7.16], frame=7}
Connected event {name=d7.16, parents=[D7.15, c7.16], frame=7}
Connected event {name=b7.17, parents=[b7.16, d7.16], frame=7}
Connected event {name=c7.17, parents=[c7.16, d7.16], frame=7}
Connected event {name=a7.18, parents=[a7.17, c7.17], frame=7}
Connected event {name=c7.18, parents=[c7.17, a7.18], frame=7}
Connected event {name=d7.17, parents=[d7.16, a7.17], frame=7}
Connected event {name=B8.18, parents=[b7.17, d7.17], frame=8, root}

    Frame 5 is decided: Atropos is B5.10. Election votes:
    Every line contains votes from a root, for each subject. y is yes, n is no. Upper case means 'decided'. '-' means that subject was already decided when root was processed.
    A6.12: yyyn
    D6.12: yyyy
    C6.12: yyyn
    B6.13: yyyy
    C7.14: YYYy
    B7.15: ---y
    D7.15: ---y
    A7.16: ---y
    B8.18: ---Y
    
    Frame 6 is decided: Atropos is B6.13. Election votes:
    Every line contains votes from a root, for each subject. y is yes, n is no. Upper case means 'decided'. '-' means that subject was already decided when root was processed.
    A7.16: yyyn
    B7.15: yyyn
    D7.15: yyyn
    C7.14: yyyn
    B8.18: YYYN

Connected event {name=b8.19, parents=[B8.18, c7.18], frame=8}
Connected event {name=D8.18, parents=[d7.17, B8.18], frame=8, root}
Connected event {name=A8.19, parents=[a7.18, D8.18], frame=8, root}
Connected event {name=C8.19, parents=[c7.18, A8.19], frame=8, root}
Connected event {name=d8.19, parents=[D8.18, A8.19], frame=8}
Connected event {name=a8.20, parents=[A8.19, d8.19], frame=8}
Connected event {name=B9.20, parents=[b8.19, d8.19], frame=9, root}
Connected event {name=C9.20, parents=[C8.19, d8.19], frame=9, root}
Connected event {name=D9.20, parents=[d8.19, C9.20], frame=9, root}
```

# Порядок добавления событий

Голоса корней не зависят от порядка добавления событий, потому что голос формируется основываясь на подграфе корня.

При другом порядке добавления событий выбор может определяться несколько другими событиями, но выбранные метки будут одинаковыми (если только больше 1/3 участников не будут византийскими).

# Блоки

Когда новый Atropos будет определен, новый блок будет содержать все события в подграфе Atropos’a, которые не были включены в подграфы любых предыдущих Atropos’ов.

События в блоке упорядочиваются по времени Лампорта, затем по хэшу события. Упорядочивание по времени Лампорта гарантирует, что родительские события расположены раньше своих дочерних событий.

Блок содержит только `MaxValidatorEventsInBlock` самых последних событий каждого валидатора без форков (без мошенников). Причина ограничения заключается в предотвращении потенциально бесконечных блоков.

Блок содержит только события с транзакциями, чтобы оптимизировать извлечение транзакций блока.

![](https://raw.githubusercontent.com/wiki/Fantom-foundation/go-opera/images/blocks1.png)